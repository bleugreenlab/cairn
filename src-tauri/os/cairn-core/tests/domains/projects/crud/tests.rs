use cairn_core::models::CreateProject;
use cairn_core::projects::crud::*;
use cairn_core_base::project_config_store::ProjectConfigStore;
use cairn_core_base::projects::crud::{create_db, get_db, unhide_workspace_project_db};
use cairn_core_base::services::Clock;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::path::Path;
use std::sync::Arc;
use tempfile::tempdir;

pub(super) fn run_git(args: &[&str], dir: &Path) -> Result<(), String> {
    let output = cairn_platform::env::git()
        .args(args)
        .current_dir(dir)
        .output()
        .map_err(|error| error.to_string())?;
    output
        .status
        .success()
        .then_some(())
        .ok_or_else(|| String::from_utf8_lossy(&output.stderr).into_owned())
}

struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> i64 {
        1234
    }
    fn now_u64(&self) -> u64 {
        1234
    }
}

async fn migrated_db() -> LocalDb {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.keep().join("cairn.db"))
        .await
        .unwrap();
    db
}

fn github_checkout(root: &Path, origin: &str) {
    std::fs::create_dir_all(root).unwrap();
    run_git(&["init", "-q", "-b", "main"], root).unwrap();
    let offline = root.join("offline").display().to_string();
    for prefix in ["git@github.com:", "https://github.com/"] {
        run_git(
            &[
                "config",
                "--add",
                &format!("url.{offline}/.insteadOf"),
                prefix,
            ],
            root,
        )
        .unwrap();
    }
    run_git(&["config", "remote.origin.url", origin], root).unwrap();
    cairn_vcs::init::ensure_initial_commit(root).unwrap();
}

fn in_tree_input(
    key: &str,
    path: &Path,
    upstream: Option<ProjectUpstreamFixture>,
) -> CreateProject {
    CreateProject {
        upstream: upstream.map(
            |(full_name, default_branch)| cairn_core::models::ProjectUpstream {
                full_name: full_name.into(),
                default_branch: default_branch.into(),
            },
        ),
        id: None,
        name: key.into(),
        key: key.into(),
        repo_path: path.to_string_lossy().into_owned(),
        config_source: cairn_core::models::CreateProjectConfigSource::InTree,
    }
}

type ProjectUpstreamFixture = (&'static str, &'static str);

fn fork_lookup(
    request: cairn_core::projects::inspection::GhRequest,
) -> std::future::Ready<Result<Vec<u8>, cairn_core::projects::subprocess::GhError>> {
    use cairn_core::projects::inspection::GhRequest;
    let body = match request {
        GhRequest::Repository(name) if name == "me/repo" => {
            r#"{"isFork":true,"viewerPermission":"ADMIN","parent":{"name":"repo","owner":{"login":"up"}},"defaultBranchRef":{"name":"main"}}"#
        }
        GhRequest::Repository(name) if name == "up/repo" => {
            r#"{"isFork":false,"viewerPermission":"READ","parent":null,"defaultBranchRef":{"name":"trunk"}}"#
        }
        other => panic!("unexpected lookup {other:?}"),
    };
    std::future::ready(Ok(body.as_bytes().to_vec()))
}

async fn project_key_exists(db: &LocalDb, key: &str) -> bool {
    db.query_opt_text("SELECT id FROM projects WHERE key = ?1", (key.to_owned(),))
        .await
        .unwrap()
        .is_some()
}

#[tokio::test]
async fn an_owned_fork_records_its_upstream_and_gains_the_remote() {
    let db = migrated_db().await;
    for (key, origin, expected_remote) in [
        (
            "sshfork",
            "git@github.com:me/repo.git",
            "git@github.com:up/repo.git",
        ),
        (
            "webfork",
            "https://github.com/me/repo",
            "https://github.com/up/repo.git",
        ),
    ] {
        let temp = tempdir().unwrap();
        let repo = temp.path().join(key);
        github_checkout(&repo, origin);
        let mut input = in_tree_input(key, &repo, None);
        input.upstream =
            cairn_core::projects::inspection::resolve_upstream_with(repo.clone(), fork_lookup)
                .await;
        let project = create(&db, &FixedClock, input, None, None, "test-device")
            .await
            .unwrap();
        assert_eq!(project.upstream_full_name.as_deref(), Some("up/repo"));
        assert_eq!(project.upstream_default_branch.as_deref(), Some("trunk"));
        assert_eq!(
            git_stdout(&repo, &["config", "--get", "remote.upstream.url"]),
            expected_remote
        );
        let reread = get_db(&db, &project.id).await.unwrap().unwrap();
        assert_eq!(reread.upstream_full_name.as_deref(), Some("up/repo"));
    }
}

#[tokio::test]
async fn a_non_fork_or_unknown_lookup_leaves_the_checkout_unchanged() {
    use cairn_core::projects::inspection::{resolve_upstream_with, GhRequest};
    use cairn_core::projects::subprocess::GhError;
    let db = migrated_db().await;
    let plain = |_: GhRequest| {
        std::future::ready(Ok::<_, GhError>(
                br#"{"isFork":false,"viewerPermission":"ADMIN","parent":null,"defaultBranchRef":{"name":"main"}}"#.to_vec(),
            ))
    };
    let timed_out = |_: GhRequest| std::future::ready(Err::<Vec<u8>, _>(GhError::TimedOut));
    for (key, nonfork) in [("nonfork", true), ("unknown", false)] {
        let temp = tempdir().unwrap();
        let repo = temp.path().join(key);
        github_checkout(&repo, "git@github.com:me/repo.git");
        let before = std::fs::read(repo.join(".git/config")).unwrap();
        let upstream = if nonfork {
            resolve_upstream_with(repo.clone(), plain).await
        } else {
            resolve_upstream_with(repo.clone(), timed_out).await
        };
        assert_eq!(upstream, None);
        let mut input = in_tree_input(key, &repo, None);
        input.upstream = upstream;
        let project = create(&db, &FixedClock, input, None, None, "test-device")
            .await
            .unwrap();
        assert_eq!(
            (project.upstream_full_name, project.upstream_default_branch),
            (None, None)
        );
        assert_eq!(std::fs::read(repo.join(".git/config")).unwrap(), before);
    }
}

#[tokio::test]
async fn a_conflicting_upstream_remote_is_never_rewritten() {
    let db = migrated_db().await;
    let temp = tempdir().unwrap();
    let repo = temp.path().join("conflict");
    github_checkout(&repo, "git@github.com:me/repo.git");
    run_git(
        &[
            "remote",
            "add",
            "upstream",
            "git@github.com:mine/elsewhere.git",
        ],
        &repo,
    )
    .unwrap();
    let before = std::fs::read(repo.join(".git/config")).unwrap();

    let upstream =
        cairn_core::projects::inspection::resolve_upstream_with(repo.clone(), fork_lookup).await;
    assert_eq!(upstream, None);

    let input = in_tree_input("conflict", &repo, Some(("up/repo", "trunk")));
    let error = create(&db, &FixedClock, input, None, None, "test-device")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("mine/elsewhere"), "{error}");
    assert!(error.contains("rolled back"), "{error}");
    assert!(!project_key_exists(&db, "conflict").await);
    assert_eq!(std::fs::read(repo.join(".git/config")).unwrap(), before);
}

#[tokio::test]
async fn a_failed_remote_add_rolls_the_project_back() {
    let db = migrated_db().await;
    let temp = tempdir().unwrap();
    let repo = temp.path().join("locked");
    github_checkout(&repo, "https://github.com/me/repo");
    std::fs::write(repo.join(".git/config.lock"), "").unwrap();
    let input = in_tree_input("locked", &repo, Some(("up/repo", "trunk")));
    let error = create(&db, &FixedClock, input, None, None, "test-device")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("remote add upstream"), "{error}");
    assert!(!project_key_exists(&db, "locked").await);
}

#[test]
fn a_client_cannot_supply_an_upstream() {
    let input: CreateProject = serde_json::from_value(serde_json::json!({
        "name": "n",
        "key": "k",
        "repoPath": "/tmp/x",
        "upstream": {"fullName": "evil/repo", "defaultBranch": "main"},
    }))
    .unwrap();
    assert_eq!(input.upstream, None);
}

fn workspace_input(id: &str, path: &Path) -> CreateProject {
    CreateProject {
        upstream: None,
        id: Some(id.into()),
        name: id.into(),
        key: id.into(),
        repo_path: path.to_string_lossy().into_owned(),
        config_source: cairn_core::models::CreateProjectConfigSource::Workspace,
    }
}

#[tokio::test]
async fn workspace_creation_bootstraps_plain_and_unborn_without_checkout_config() {
    let db = migrated_db().await;
    let home = tempdir().unwrap();
    let principal = cairn_common::identity::PrincipalRef::Machine {
        device_id: "creation-test".into(),
    };
    for unborn in [false, true] {
        let repo = tempdir().unwrap();
        if unborn {
            run_git(&["init", "-q", "-b", "main"], repo.path()).unwrap();
        }
        std::fs::write(repo.path().join("code.txt"), "code\n").unwrap();
        let id = if unborn { "unborn" } else { "plain" };
        let project = create_with_workspace_config(
            &db,
            &FixedClock,
            workspace_input(id, repo.path()),
            None,
            None,
            home.path(),
            &principal,
            "test-device",
        )
        .await
        .unwrap();
        assert_eq!(project.config_source, "workspace");
        assert!(!repo.path().join(".cairn").exists());
        assert_eq!(git_stdout(repo.path(), &["show", "HEAD:code.txt"]), "code");
        let store = ProjectConfigStore::open(home.path(), id).unwrap();
        let snapshot = store.snapshot().unwrap();
        assert_eq!(
            snapshot.file("config.yaml").unwrap().unwrap(),
            cairn_core::config::project_settings::default_project_config_template().as_bytes()
        );
        assert_eq!(
            git_stdout(
                snapshot.repo_path(),
                &["rev-list", "--count", "refs/heads/config"]
            ),
            "2"
        );
        let message = git_stdout(
            snapshot.repo_path(),
            &["log", "-1", "--format=%B", "refs/heads/config"],
        );
        assert!(message.contains("creation-test"), "{message}");
        assert_eq!(
            db.query_opt_text(
                "SELECT group_concat(name) FROM threads WHERE project_id = ?1",
                (id,)
            )
            .await
            .unwrap()
            .as_deref(),
            Some("root")
        );
    }
}

#[tokio::test]
async fn workspace_creation_rolls_back_when_default_publication_cannot_prepare_a_view() {
    let db = migrated_db().await;
    let home = tempdir().unwrap();
    let repo = tempdir().unwrap();
    run_git(&["init", "-q", "-b", "main"], repo.path()).unwrap();
    cairn_vcs::init::ensure_initial_commit(repo.path()).unwrap();
    let head = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
    std::fs::write(home.path().join("project-config-views"), "blocked").unwrap();
    let principal = cairn_common::identity::PrincipalRef::Machine {
        device_id: "rollback-test".into(),
    };
    let error = create_with_workspace_config(
        &db,
        &FixedClock,
        workspace_input("failed-default", repo.path()),
        None,
        None,
        home.path(),
        &principal,
        "test-device",
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("rolled back"), "{error}");
    assert!(error.to_string().contains("was removed"), "{error}");
    assert!(get_db(&db, "failed-default").await.unwrap().is_none());
    let stores = home.path().join("project-config");
    assert_eq!(std::fs::read_dir(&stores).unwrap().count(), 0);
    assert_eq!(git_stdout(repo.path(), &["rev-parse", "HEAD"]), head);
    assert!(!repo.path().join(".cairn").exists());

    std::fs::remove_file(home.path().join("project-config-views")).unwrap();
    let retried = create_with_workspace_config(
        &db,
        &FixedClock,
        workspace_input("failed-default", repo.path()),
        None,
        None,
        home.path(),
        &principal,
        "test-device",
    )
    .await
    .unwrap();
    assert_eq!(retried.id, "failed-default");
    let snapshot = ProjectConfigStore::open(home.path(), "failed-default")
        .unwrap()
        .snapshot()
        .unwrap();
    assert!(snapshot.file("config.yaml").unwrap().is_some());
    assert_eq!(
        git_stdout(
            snapshot.repo_path(),
            &["rev-list", "--count", "refs/heads/config"]
        ),
        "2"
    );

    let other = cairn_common::identity::PrincipalRef::Machine {
        device_id: "earlier-owner".into(),
    };
    let existing = ProjectConfigStore::initialize(home.path(), "preexisting", &other).unwrap();
    let existing_head = git_stdout(
        existing.snapshot().unwrap().repo_path(),
        &["rev-parse", "refs/heads/config"],
    );
    let refused = create_with_workspace_config(
        &db,
        &FixedClock,
        workspace_input("preexisting", repo.path()),
        None,
        None,
        home.path(),
        &principal,
        "test-device",
    )
    .await
    .unwrap_err();
    assert!(refused.to_string().contains("already exists"), "{refused}");
    assert!(get_db(&db, "preexisting").await.unwrap().is_none());
    assert_eq!(
        git_stdout(
            &stores.join("preexisting"),
            &["rev-parse", "refs/heads/config"]
        ),
        existing_head
    );

    let missing = repo.path().join("must-not-be-created");
    let invalid = cairn_common::identity::PrincipalRef::Machine {
        device_id: String::new(),
    };
    assert!(create_with_workspace_config(
        &db,
        &FixedClock,
        workspace_input("invalid-author", &missing),
        None,
        None,
        home.path(),
        &invalid,
        "test-device",
    )
    .await
    .is_err());
    assert!(!missing.exists());
    assert!(get_db(&db, "invalid-author").await.unwrap().is_none());
}

#[tokio::test]
async fn project_deletion_releases_target_and_cross_project_thread_endorsements() {
    use cairn_core::execution::placement::endorsement::{shares_of, support_for, Support};
    let db = Arc::new(migrated_db().await);
    db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('gone','default','Gone','gone','',1,1),('kept','default','Kept','kept','',1,1);
             INSERT INTO threads(id,project_id,name,created_at,updated_at)
             VALUES('gone-thread','gone','gone-thread',1,1),('kept-thread','kept','kept-thread',1,1);
             INSERT INTO issues(id,project_id,number,title,created_at,updated_at)
             VALUES('gone-issue','gone',1,'Gone',1,1),('kept-issue','kept',1,'Kept',1,1);
             INSERT INTO issue_endorsements(issue_id,principal_key,reason,since)
             VALUES('gone-issue','thread:kept-thread','target deleted',1),
                   ('kept-issue','thread:kept-thread','survives',1),
                   ('kept-issue','thread:gone-thread','pool deleted',1);"
        ).await.unwrap();
    let dbs = [db.clone()];
    let before = shares_of(&dbs, "kept-thread").await.unwrap();
    assert_eq!(before.len(), 2);
    assert!(before.iter().all(|share| share.share == Support::share(2)));

    assert!(delete_db(&db, "gone", "").await.is_err());
    assert!(get_db(&db, "gone").await.unwrap().is_some());
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM issue_endorsements WHERE ended_at IS NULL",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        3
    );
    assert!(delete_db(&db, "gone", "installation-delete").await.unwrap());
    assert!(get_db(&db, "gone").await.unwrap().is_none());
    assert!(shares_of(&dbs, "gone-thread").await.unwrap().is_empty());
    let remaining = shares_of(&dbs, "kept-thread").await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].issue_id, "kept-issue");
    assert_eq!(remaining[0].share, Support::share(1));
    let supporters = support_for(&dbs, "kept-issue").await.unwrap();
    assert_eq!(supporters.len(), 1);
    assert_eq!(supporters[0].thread_id, "kept-thread");
    assert_eq!(supporters[0].share, Support::share(1));
    assert_eq!(db.query_one("SELECT COUNT(*) FROM issue_endorsements WHERE principal_key='thread:gone-thread' AND ended_at IS NULL", (), |row| row.i64(0)).await.unwrap(), 0);
    let events = db.query_all(
            "SELECT issue_id,cause,actor_json,appearance_json FROM issue_endorsement_events WHERE action='release' ORDER BY issue_id",
            (), |row| Ok((row.text(0)?,row.text(1)?,row.text(2)?,row.text(3)?)),
        ).await.unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!((&*events[0].0, &*events[0].1), ("gone-issue", "deleted"));
    assert_eq!(
        (&*events[1].0, &*events[1].1),
        ("kept-issue", "thread_deleted")
    );
    for (_, _, actor, appearance) in events {
        let authorship = cairn_core_base::issues::authorship::decode_issue_authorship(
            Some(actor),
            Some(appearance),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            authorship.author,
            cairn_common::identity::PrincipalRef::Machine {
                device_id: "installation-delete".into()
            }
        );
    }
}

#[tokio::test]
async fn delete_releases_the_project_key_for_reuse() {
    let db = migrated_db().await;
    let input = |id: &str| CreateProject {
        upstream: None,
        config_source: cairn_core::models::CreateProjectConfigSource::InTree,
        id: Some(id.to_string()),
        name: id.to_string(),
        key: "Reusable".to_string(),
        repo_path: String::new(),
    };

    create(&db, &FixedClock, input("first"), None, None, "test-device")
        .await
        .unwrap();
    delete_db(&db, "first", "test-device").await.unwrap();
    let replacement = create(&db, &FixedClock, input("second"), None, None, "test-device")
        .await
        .unwrap();

    assert_eq!(replacement.id, "second");
}

#[tokio::test]
async fn create_initializes_the_coordinate_store_before_returning() {
    let Some(jj_binary_path) = cairn_core_base::jj::tests::jj_bin() else {
        eprintln!(
            "skipping create_initializes_the_coordinate_store_before_returning: jj not resolvable"
        );
        return;
    };
    let db = migrated_db().await;
    let repo = tempdir().unwrap();
    let config_dir = tempdir().unwrap();
    let store_dir = cairn_core_base::jj::project_store_dir(config_dir.path(), repo.path());
    assert!(!cairn_core_base::jj::is_jj_dir(&store_dir));

    create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("store-ready".to_string()),
            name: "Store Ready".to_string(),
            key: "READY".to_string(),
            repo_path: repo.path().to_string_lossy().to_string(),
        },
        None,
        Some(StoreInit {
            jj_binary_path: &jj_binary_path,
            config_dir: config_dir.path(),
        }),
        "test-device",
    )
    .await
    .unwrap();

    assert!(cairn_core_base::jj::is_jj_dir(&store_dir));
}

#[tokio::test]
async fn create_from_a_plain_folder_needs_no_git_cli() {
    const REPO: &str = "CAIRN_TEST_NO_GIT_REPO";
    const CONFIG: &str = "CAIRN_TEST_NO_GIT_CONFIG";
    const JJ: &str = "CAIRN_TEST_NO_GIT_JJ";
    if let (Some(repo), Some(config)) = (std::env::var_os(REPO), std::env::var_os(CONFIG)) {
        let jj_binary_path = std::env::var(JJ).ok().filter(|path| !path.is_empty());
        let db = migrated_db().await;
        create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: cairn_core::models::CreateProjectConfigSource::InTree,
                id: Some("no-git".to_string()),
                name: "No Git".to_string(),
                key: "NOGIT".to_string(),
                repo_path: repo.to_string_lossy().to_string(),
            },
            None,
            jj_binary_path.as_deref().map(|jj_binary_path| StoreInit {
                jj_binary_path,
                config_dir: Path::new(&config),
            }),
            "test-device",
        )
        .await
        .unwrap();
        return;
    }

    let jj_binary_path = cairn_core_base::jj::tests::jj_bin().and_then(|jj| {
        if Path::new(&jj).is_absolute() {
            Some(jj)
        } else {
            cairn_platform::env::find_binary(&jj).ok()
        }
    });
    let repo = tempdir().unwrap();
    let config_dir = tempdir().unwrap();
    let no_tools = tempdir().unwrap();
    std::fs::write(repo.path().join("notes.txt"), "ship me\n").unwrap();
    let name = format!(
        "{}::create_from_a_plain_folder_needs_no_git_cli",
        module_path!().split_once("::").unwrap().1
    );
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact", "--nocapture"])
        .env(REPO, repo.path())
        .env(CONFIG, config_dir.path())
        .env(JJ, jj_binary_path.as_deref().unwrap_or_default())
        .env("PATH", no_tools.path())
        .env(cairn_platform::env::GIT_UNAVAILABLE_FOR_TEST, "1")
        .output()
        .unwrap();
    let report = format!(
        "{}{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(child.status.success(), "{report}");
    assert!(
        report.contains("1 passed"),
        "the child ran no test: {report}"
    );

    assert_eq!(
        git_stdout(repo.path(), &["symbolic-ref", "HEAD"]),
        "refs/heads/main"
    );
    let committed = git_stdout(repo.path(), &["ls-tree", "-r", "--name-only", "HEAD"]);
    assert!(committed.lines().any(|path| path == "notes.txt"));
    assert!(committed.lines().any(|path| path == ".cairn/config.yaml"));
    assert_eq!(git_stdout(repo.path(), &["status", "--porcelain"]), "");
    if jj_binary_path.is_some() {
        let store_dir = cairn_core_base::jj::project_store_dir(config_dir.path(), repo.path());
        let head = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
        assert_eq!(
            cairn_vcs::resolve_coordinate(&store_dir, "main")
                .await
                .unwrap(),
            head
        );
    } else {
        eprintln!("jj not resolvable: the store step of create_from_a_plain_folder_needs_no_git_cli did not run");
    }
}

#[tokio::test]
async fn create_stores_and_resolves_the_canonical_project_key() {
    let db = migrated_db().await;
    let project = create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("mixed-case".to_string()),
            name: "Mixed Case".to_string(),
            key: "LCLTW".to_string(),
            repo_path: String::new(),
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();

    assert_eq!(project.key, "lcltw");
    assert_eq!(
        cairn_core_base::run_context::project_id_by_key(&db, "LCLTW")
            .await
            .unwrap(),
        project.id
    );
    assert_eq!(
        cairn_core_base::run_context::project_id_by_key(&db, "lcltw")
            .await
            .unwrap(),
        project.id
    );
}

#[tokio::test]
async fn create_explicitly_refuses_a_duplicate_canonical_project_key() {
    let db = migrated_db().await;
    for (id, key) in [("first", "abc"), ("second", "ABC")] {
        let result = create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: cairn_core::models::CreateProjectConfigSource::InTree,
                id: Some(id.to_string()),
                name: id.to_string(),
                key: key.to_string(),
                repo_path: String::new(),
            },
            None,
            None,
            "test-device",
        )
        .await;
        if id == "first" {
            result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err().to_string(),
                "a project with key 'abc' already exists"
            );
        }
    }
}

#[tokio::test]
async fn create_existing_empty_git_repo_creates_initial_commit() {
    let db = migrated_db().await;
    let repo = tempdir().unwrap();
    run_git(&["init", "-b", "main"], repo.path()).unwrap();

    create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("empty-repo".to_string()),
            name: "Empty Repo".to_string(),
            key: "ER".to_string(),
            repo_path: repo.path().to_string_lossy().to_string(),
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();

    let output = std::process::Command::new("git")
        .args(["rev-parse", "--verify", "HEAD"])
        .current_dir(repo.path())
        .output()
        .unwrap();
    assert!(output.status.success());

    let status = std::process::Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(repo.path())
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&status.stdout).trim().is_empty());
}

fn git_stdout(repo: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

#[tokio::test]
async fn create_non_git_folder_commits_contents_and_config_on_main() {
    let db = migrated_db().await;
    let repo = tempdir().unwrap();
    std::fs::write(repo.path().join("notes.txt"), "ship me\n").unwrap();

    let project = create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("plain-folder".to_string()),
            name: "Plain Folder".to_string(),
            key: "PLAIN".to_string(),
            repo_path: repo.path().to_string_lossy().to_string(),
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();

    assert!(repo.path().join(".git").exists());
    assert_eq!(
        git_stdout(repo.path(), &["branch", "--show-current"]),
        "main"
    );
    let committed = git_stdout(repo.path(), &["ls-tree", "-r", "--name-only", "HEAD"]);
    assert!(committed.lines().any(|path| path == "notes.txt"));
    assert!(committed.lines().any(|path| path == ".cairn/config.yaml"));
    assert_eq!(project.default_branch.as_deref(), Some("main"));
    assert_eq!(
        get_db(&db, "plain-folder")
            .await
            .unwrap()
            .unwrap()
            .default_branch
            .as_deref(),
        Some("main")
    );
}

#[tokio::test]
async fn create_healthy_repository_preserves_head_and_branch() {
    let db = migrated_db().await;
    let repo = tempdir().unwrap();
    run_git(&["init", "-q", "-b", "trunk"], repo.path()).unwrap();
    cairn_core::config::project_settings::create_default_project_config(repo.path()).unwrap();
    std::fs::write(repo.path().join("file.txt"), "existing\n").unwrap();
    run_git(&["add", "-A"], repo.path()).unwrap();
    run_git(
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@local.invalid",
            "commit",
            "-q",
            "-m",
            "existing",
        ],
        repo.path(),
    )
    .unwrap();
    let head_before = git_stdout(repo.path(), &["rev-parse", "HEAD"]);

    let project = create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("healthy".to_string()),
            name: "Healthy".to_string(),
            key: "HEALTHY".to_string(),
            repo_path: repo.path().to_string_lossy().to_string(),
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();

    assert_eq!(git_stdout(repo.path(), &["rev-parse", "HEAD"]), head_before);
    assert_eq!(project.default_branch.as_deref(), Some("trunk"));
}

#[tokio::test]
async fn create_mirrors_a_declared_default_over_the_detected_branch() {
    let db = migrated_db().await;
    let repo = tempdir().unwrap();
    run_git(&["init", "-q", "-b", "trunk"], repo.path()).unwrap();
    std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
    std::fs::write(
        repo.path().join(".cairn/config.yaml"),
        "defaultBranch: develop\n",
    )
    .unwrap();
    run_git(&["add", "-A"], repo.path()).unwrap();
    run_git(
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@local.invalid",
            "commit",
            "-q",
            "-m",
            "declare",
        ],
        repo.path(),
    )
    .unwrap();

    let project = create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("declared".to_string()),
            name: "Declared".to_string(),
            key: "DECLARED".to_string(),
            repo_path: repo.path().to_string_lossy().to_string(),
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();

    assert_eq!(project.default_branch.as_deref(), Some("develop"));
    assert_eq!(
        get_db(&db, "declared")
            .await
            .unwrap()
            .unwrap()
            .default_branch
            .as_deref(),
        Some("develop")
    );
}

#[tokio::test]
async fn create_nested_folder_initializes_repository_at_selected_root() {
    let db = migrated_db().await;
    let parent = tempdir().unwrap();
    run_git(&["init", "-q", "-b", "parent"], parent.path()).unwrap();
    let nested = parent.path().join("selected");
    std::fs::create_dir(&nested).unwrap();
    std::fs::write(nested.join("nested.txt"), "nested\n").unwrap();

    create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("nested".to_string()),
            name: "Nested".to_string(),
            key: "NESTED".to_string(),
            repo_path: nested.to_string_lossy().to_string(),
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();

    assert!(nested.join(".git").exists());
    assert_eq!(git_stdout(&nested, &["branch", "--show-current"]), "main");
    assert!(
        git_stdout(&nested, &["ls-tree", "-r", "--name-only", "HEAD"])
            .lines()
            .any(|path| path == "nested.txt")
    );
}

#[tokio::test]
async fn create_rejects_a_nonexistent_explicit_repository_path() {
    let db = migrated_db().await;
    let root = tempdir().unwrap();
    let missing = root.path().join("missing");

    create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("missing-repo".to_string()),
            name: "Missing Repo".to_string(),
            key: "MISSING".to_string(),
            repo_path: missing.to_string_lossy().to_string(),
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap_err();

    assert!(get_db(&db, "missing-repo").await.unwrap().is_none());
    assert!(!missing.exists());
}

#[tokio::test]
async fn create_repository_failure_does_not_insert_project_row() {
    let db = migrated_db().await;
    let root = tempdir().unwrap();
    let not_a_directory = root.path().join("file");
    std::fs::write(&not_a_directory, "not a directory").unwrap();

    let result = create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("broken".to_string()),
            name: "Broken".to_string(),
            key: "BROKEN".to_string(),
            repo_path: not_a_directory.to_string_lossy().to_string(),
        },
        None,
        None,
        "test-device",
    )
    .await;

    assert!(result.is_err());
    assert!(get_db(&db, "broken").await.unwrap().is_none());
}

async fn insert_duplicate_project(db: &LocalDb, id: &str) {
    create_db(
        db,
        &FixedClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some(id.to_string()),
            name: "Existing".to_string(),
            key: format!("{id}-existing"),
            repo_path: String::new(),
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn rejected_create_does_not_mutate_plain_folder() {
    let db = migrated_db().await;
    insert_duplicate_project(&db, "duplicate-plain").await;
    let folder = tempdir().unwrap();
    std::fs::write(folder.path().join("notes.txt"), "unchanged\n").unwrap();

    let result = create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: Some("duplicate-plain".to_string()),
            name: "Duplicate".to_string(),
            key: "DUPLICATE".to_string(),
            repo_path: folder.path().to_string_lossy().to_string(),
        },
        None,
        None,
        "test-device",
    )
    .await;

    assert!(result.is_err());
    assert!(!folder.path().join(".git").exists());
    assert!(!folder.path().join(".cairn").exists());
    assert_eq!(
        std::fs::read_to_string(folder.path().join("notes.txt")).unwrap(),
        "unchanged\n"
    );
}

#[tokio::test]
async fn the_workspace_project_seeded_from_the_resolved_home_lies_inside_the_seal() {
    let db = migrated_db().await;
    let home = cairn_core::config::get_config_dir().unwrap();
    seed_workspace_project_db(&db, &FixedClock, &home)
        .await
        .unwrap();
    let workspace = get_db(&db, "workspace")
        .await
        .unwrap()
        .expect("workspace row");
    let seal = std::env::var_os(cairn_common::test_seal::SEALED_ENV)
        .map(std::path::PathBuf::from)
        .expect("the test process is sealed before main");
    assert!(
        cairn_common::test_seal::is_within(&seal, Path::new(&workspace.repo_path)),
        "the workspace repo_path {} escapes the seal {}",
        workspace.repo_path,
        seal.display()
    );
}

async fn workspace_project_row(db: &LocalDb) -> serde_json::Value {
    let row = db
        .query_opt_text(
            "SELECT json_object(
                    'id', id, 'key', key, 'name', name, 'repo', repo_path,
                    'repository', repository_id, 'created', created_at, 'updated', updated_at,
                    'hidden', hidden, 'branch', default_branch
                 ) FROM projects WHERE is_workspace = 1",
            (),
        )
        .await
        .unwrap()
        .expect("workspace project");
    serde_json::from_str(&row).unwrap()
}

#[tokio::test]
async fn seed_workspace_project_is_visible_and_idempotent() {
    let db = migrated_db().await;
    seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/cairn-home"))
        .await
        .unwrap();
    let original = workspace_project_row(&db).await;
    assert_eq!(
        original,
        serde_json::json!({
            "id": "workspace", "key": "ws", "name": "Workspace", "repo": "/tmp/cairn-home",
            "repository": "workspace", "created": 1234, "updated": 1234,
            "hidden": 0, "branch": "main"
        })
    );
    seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/other"))
        .await
        .unwrap();
    assert_eq!(workspace_project_row(&db).await, original);
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM projects WHERE is_workspace = 1", ())
            .await
            .unwrap(),
        Some(1)
    );
}

async fn root_threads(db: &LocalDb, project_id: &str) -> usize {
    cairn_core_base::threads::queries::list(db, project_id)
        .await
        .unwrap()
        .iter()
        .filter(|thread| thread.is_root)
        .count()
}

#[tokio::test]
async fn a_new_project_and_a_fresh_workspace_are_born_with_a_root_thread() {
    let db = migrated_db().await;
    let project = create(
        &db,
        &FixedClock,
        CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: None,
            name: "Born".into(),
            key: "born".into(),
            repo_path: String::new(),
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();
    assert_eq!(root_threads(&db, &project.id).await, 1);
    delete_db(&db, &project.id, "test-device").await.unwrap();
    assert_eq!(
        db.query_opt_i64("SELECT count(*) FROM threads", ())
            .await
            .unwrap(),
        Some(0),
        "deleting the project takes its root thread with it"
    );

    for _ in 0..2 {
        seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/cairn-home"))
            .await
            .unwrap();
        assert_eq!(root_threads(&db, "workspace").await, 1);
    }
}

#[tokio::test]
async fn booting_an_existing_workspace_leaves_its_root_to_the_operator() {
    let db = migrated_db().await;
    insert_legacy_workspace_project(&db).await;
    seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/cairn-home"))
        .await
        .unwrap();
    assert_eq!(root_threads(&db, "workspace").await, 0);
}

async fn insert_legacy_workspace_project(db: &LocalDb) {
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, repository_id,
                                   default_branch, created_at, updated_at, hidden, is_workspace)
             VALUES ('workspace', 'default', 'Original Workspace', 'WS', '/tmp/original',
                     'workspace', 'trunk', 10, 20, 1, 1)",
        (),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn seed_workspace_project_repairs_only_the_legacy_key() {
    let db = migrated_db().await;
    insert_legacy_workspace_project(&db).await;
    let mut expected = workspace_project_row(&db).await;
    expected["key"] = serde_json::json!("ws");

    for root in ["/tmp/new", "/tmp/other"] {
        seed_workspace_project_db(&db, &FixedClock, Path::new(root))
            .await
            .unwrap();
        assert_eq!(workspace_project_row(&db).await, expected);
    }
}

#[tokio::test]
async fn seed_workspace_project_refuses_a_key_owned_by_another_project() {
    let db = migrated_db().await;
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('other', 'default', 'Other', 'ws', '/tmp/other', 30, 40)",
        (),
    )
    .await
    .unwrap();

    assert!(
        seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/home"))
            .await
            .is_err()
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM projects", ())
            .await
            .unwrap(),
        Some(1)
    );

    insert_legacy_workspace_project(&db).await;
    let legacy = workspace_project_row(&db).await;
    assert!(
        seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/home"))
            .await
            .is_err()
    );
    assert_eq!(workspace_project_row(&db).await, legacy);
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM projects WHERE id = 'other' AND key = 'ws'
                 AND name = 'Other' AND repo_path = '/tmp/other' AND is_workspace = 0
                 AND created_at = 30 AND updated_at = 40",
            (),
        )
        .await
        .unwrap(),
        Some(1)
    );
}

#[tokio::test]
async fn unhide_workspace_project_backfills_existing_hidden_rows() {
    let db = migrated_db().await;
    seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/cairn-home"))
        .await
        .unwrap();
    db.write(|conn| {
        Box::pin(async move {
            conn.execute("UPDATE projects SET hidden = 1 WHERE id = 'workspace'", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    unhide_workspace_project_db(&db).await.unwrap();
    unhide_workspace_project_db(&db).await.unwrap();

    let hidden = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT hidden FROM projects WHERE id = 'workspace'", ())
                    .await?;
                let row = rows.next().await?.expect("workspace row");
                row.i64(0)
            })
        })
        .await
        .unwrap();

    assert_eq!(hidden, 0);
}

#[test]
fn parse_ls_remote_symref_extracts_branch_and_ignores_sha_line() {
    let detached = "abc123def456\tHEAD\n";
    assert_eq!(parse_ls_remote_symref(detached), None);

    let slashed = "ref: refs/heads/release/2.0\tHEAD\n";
    assert_eq!(
        parse_ls_remote_symref(slashed).as_deref(),
        Some("release/2.0")
    );
}
