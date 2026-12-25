use cairn_core::internal::orchestrator::base_advance::DefaultReconcileProject;
use cairn_core::internal::orchestrator::upstream_sync::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn project(full_name: Option<&str>, tracking: bool) -> DefaultReconcileProject {
    DefaultReconcileProject {
        id: "p".into(),
        repo_path: "/tmp/p".into(),
        default_branch: "main".into(),
        upstream_full_name: full_name.map(str::to_string),
        upstream_default_branch: full_name.map(|_| "main".to_string()),
        upstream_tracking: tracking,
    }
}

#[test]
fn only_a_recorded_and_tracked_upstream_is_followed() {
    assert_eq!(
        followed(&project(Some("up/repo"), true)),
        Some(("up/repo", "main"))
    );
    assert_eq!(followed(&project(Some("up/repo"), false)), None);
    assert_eq!(followed(&project(None, true)), None);
}

#[tokio::test]
async fn tracking_defaults_on_toggles_and_is_refused_without_an_upstream() {
    let root = tempfile::tempdir().unwrap().keep();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(root.join("cairn.db"))
            .await
            .unwrap(),
    );
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('plain','default','Plain','plain','',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at,
                                  upstream_full_name,upstream_default_branch)
             VALUES('fork','default','Fork','fork','',1,1,'up/repo','main');",
    )
    .await
    .unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let tracking = |id: &'static str| {
        let db = db.clone();
        async move {
            cairn_core_base::projects::crud::get_db(&db, id)
                .await
                .unwrap()
                .unwrap()
                .upstream_tracking
        }
    };

    assert!(tracking("fork").await);
    let refused = set_tracking(&orch, "plain", true).await.unwrap_err();
    assert!(refused.contains("no upstream"), "{refused}");
    assert!(status(&orch, "plain").await.unwrap().is_none());

    set_tracking(&orch, "fork", false).await.unwrap();
    assert!(!tracking("fork").await);
    let off = status(&orch, "fork").await.unwrap().unwrap();
    assert_eq!((off.full_name.as_str(), off.tracking), ("up/repo", false));

    set_tracking(&orch, "fork", true).await.unwrap();
    assert!(tracking("fork").await);
}

fn git(dir: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn advance(root: &Path, remote: &Path, branch: &str, name: &str) -> String {
    let clone = root.join(name);
    let remote = remote.to_string_lossy();
    git(root, &["clone", "-q", &remote, &clone.to_string_lossy()]);
    git(&clone, &["checkout", "-q", "-B", branch]);
    std::fs::write(clone.join(name), name).unwrap();
    git(&clone, &["add", "-A"]);
    git(
        &clone,
        &[
            "-c",
            "user.name=u",
            "-c",
            "user.email=u@e",
            "commit",
            "-qm",
            name,
        ],
    );
    git(
        &clone,
        &["push", "-q", "origin", &format!("HEAD:refs/heads/{branch}")],
    );
    git(&clone, &["rev-parse", "HEAD"])
}

fn remote_bookmarks(orch: &Orchestrator, store: &Path) -> String {
    cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir)
        .run(
            store,
            &[
                "bookmark",
                "list",
                "--all-remotes",
                "--ignore-working-copy",
                "-T",
                "name ++ \"@\" ++ remote ++ \" \" ++ tracked ++ \"\\n\"",
            ],
            "list remote bookmarks",
        )
        .unwrap()
}

fn orchestrator(db: Arc<LocalDb>, root: &Path, jj: &str) -> Orchestrator {
    orchestrator_at(db, root, &root.join("home"), jj)
}

fn orchestrator_at(db: Arc<LocalDb>, root: &Path, home: &Path, jj: &str) -> Orchestrator {
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
    );
    Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db, search)),
        Arc::new(
            cairn_core_base::services::testing::TestServicesBuilder::new()
                .with_git(cairn_core_base::services::RealGitClient)
                .build(),
        ),
        home.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .jj_binary_path(jj)
    .build()
}

fn logged_url(upstream: &Path, log: &Path) -> String {
    let script = format!(
        "echo x >> {l}; exec git %s {u}",
        l = log.display(),
        u = upstream.display()
    );
    format!("ext::sh -c {}", script.replace(' ', "% "))
}

fn gated_url(upstream: &Path, started: &Path, gate: &Path) -> String {
    let script = format!(
        "if [ -f {s} ]; then while [ ! -f {g} ]; do sleep 0.1; done; fi; touch {s}; \
             exec git %s {u}",
        s = started.display(),
        g = gate.display(),
        u = upstream.display()
    );
    format!("ext::sh -c {}", script.replace(' ', "% "))
}

#[tokio::test]
async fn the_poll_follows_upstream_and_never_outlives_its_switch() {
    let Some(jj) = cairn_core_base::jj::tests::jj_bin() else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let (repo, origin, upstream) = (
        root.join("fork"),
        root.join("origin.git"),
        root.join("upstream.git"),
    );
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("a"), "a").unwrap();
    git(&repo, &["add", "-A"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=u",
            "-c",
            "user.email=u@e",
            "commit",
            "-qm",
            "a",
        ],
    );
    for bare in [&origin, &upstream] {
        git(
            &root,
            &[
                "clone",
                "-q",
                "--bare",
                &repo.to_string_lossy(),
                &bare.to_string_lossy(),
            ],
        );
    }
    let upstream_url = upstream.to_string_lossy().to_string();
    git(
        &repo,
        &["remote", "add", "origin", &origin.to_string_lossy()],
    );
    git(&repo, &["remote", "add", "upstream", &upstream_url]);
    git(&repo, &["config", "protocol.ext.allow", "always"]);
    git(&repo, &["fetch", "-q", "origin"]);
    let config_before = std::fs::read_to_string(repo.join(".git/config")).unwrap();

    let db = Arc::new(
        LocalDb::open_migrated_for_test(root.join("cairn.db"))
            .await
            .unwrap(),
    );
    db.execute(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,
                                  updated_at,upstream_full_name,upstream_default_branch)
             VALUES('fork','default','Fork','fork',?1,'main',1,1,'up/repo','main')",
        (repo.to_string_lossy().to_string(),),
    )
    .await
    .unwrap();
    let orch = orchestrator(db.clone(), &root, &jj);
    let env = cairn_core_base::jj::environment(&jj, &orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&env, &orch.config_dir, &repo).unwrap();
    let origin_refs = git(&repo, &["for-each-ref", "refs/remotes/origin"]);
    let upstream_refs = || {
        git(
            &repo,
            &[
                "for-each-ref",
                "--format=%(refname)",
                "refs/remotes/upstream",
            ],
        )
    };

    let tip = advance(&root, &upstream, "main", "one");
    check(&orch, &db, "fork").await;
    let first = status(&orch, "fork").await.unwrap().unwrap();
    assert_eq!(first.state, UpstreamState::Current, "{first:?}");
    assert_eq!((first.ahead, first.behind), (Some(0), Some(1)));
    assert_eq!(first.upstream_tip.as_deref(), Some(tip.as_str()));
    assert!(remote_bookmarks(&orch, &store).contains("main@upstream false"));
    assert_eq!(
        git(&repo, &["for-each-ref", "refs/remotes/origin"]),
        origin_refs
    );
    assert_eq!(
        std::fs::read_to_string(repo.join(".git/config")).unwrap(),
        config_before
    );

    let (started, gate) = (root.join("started"), root.join("gate"));
    git(
        &repo,
        &[
            "remote",
            "set-url",
            "upstream",
            &gated_url(&upstream, &started, &gate),
        ],
    );
    advance(&root, &upstream, "main", "two");
    let overtaken = {
        let (orch, db) = (orch.clone(), db.clone());
        cairn_common::task::spawn(async move { check(&orch, &db, "fork").await })
    };
    for _ in 0..100 {
        if started.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!overtaken.is_finished(), "the fetch is held open");
    tokio::time::timeout(Duration::from_secs(10), set_tracking(&orch, "fork", false))
        .await
        .expect("turning tracking off does not wait on a fetch")
        .unwrap();
    assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
    std::fs::write(&gate, "").unwrap();
    overtaken.await.unwrap();
    assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
    assert!(
        upstream_refs().contains("refs/remotes/upstream/main"),
        "the checkout's ref is the operator's and stays"
    );

    cairn_core_base::projects::crud::set_upstream_tracking_db(&db, "fork", true)
        .await
        .unwrap();
    let log = root.join("connections");
    git(
        &repo,
        &[
            "remote",
            "set-url",
            "upstream",
            &logged_url(&upstream, &log),
        ],
    );
    let fetch_lock =
        cairn_core::internal::orchestrator::base_branch_sync::repository_lock(&orch, &repo);
    let held = fetch_lock.lock().await;
    let queued = {
        let (orch, db) = (orch.clone(), db.clone());
        cairn_common::task::spawn(async move { check(&orch, &db, "fork").await })
    };
    for _ in 0..100 {
        if log.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!queued.is_finished(), "the fetch waits for the lock");
    set_tracking(&orch, "fork", false).await.unwrap();
    drop(held);
    queued.await.unwrap();
    assert_eq!(
        std::fs::read_to_string(&log).unwrap().lines().count(),
        1,
        "only the ls-remote reached upstream"
    );
    assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));

    git(&repo, &["remote", "set-url", "upstream", &upstream_url]);
    advance(&root, &upstream, "feature", "feature");
    git(&repo, &["fetch", "-q", "upstream"]);
    cairn_core_base::jj::import_git(&env, &store).unwrap();
    assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
    assert!(upstream_refs().contains("refs/remotes/upstream/feature"));

    set_tracking(&orch, "fork", true).await.unwrap();
    check(&orch, &db, "fork").await;
    cairn_core_base::jj::import_git(&env, &store).unwrap();
    let on = remote_bookmarks(&orch, &store);
    assert!(on.contains("main@upstream false"), "{on}");
    assert!(!on.contains("feature@upstream"), "{on}");

    FAIL_NEXT_FORGET.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(set_tracking(&orch, "fork", false).await.is_err());
    assert!(
        cairn_core_base::projects::crud::get_db(&db, "fork")
            .await
            .unwrap()
            .unwrap()
            .upstream_tracking
    );
    assert!(remote_bookmarks(&orch, &store).contains("main@upstream"));
    set_tracking(&orch, "fork", false).await.unwrap();
    assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
    set_tracking(&orch, "fork", true).await.unwrap();
    check(&orch, &db, "fork").await;

    for next_import_first in [true, false] {
        cairn_core_base::jj::forget_remote_bookmarks(&env, &store, "upstream", Some("feature"))
            .unwrap();
        cairn_core_base::jj::FAIL_NEXT_RESTORE.with(|fail| fail.set(true));
        assert!(cairn_core_base::jj::import_git(&env, &store).is_err());
        assert!(remote_bookmarks(&orch, &store).contains("feature@upstream"));
        if next_import_first {
            cairn_core_base::jj::import_git(&env, &store).unwrap();
        }
        settle(&orch, &db, "fork").await.unwrap();
        let settled = remote_bookmarks(&orch, &store);
        assert!(!settled.contains("feature@upstream"), "{settled}");
        assert!(settled.contains("main@upstream false"), "{settled}");
    }

    set_tracking(&orch, "fork", false).await.unwrap();
    cairn_core_base::jj::import_remote_bookmark(&env, &store, "upstream", "feature").unwrap();
    let quiet = root.join("quiet");
    git(
        &repo,
        &[
            "remote",
            "set-url",
            "upstream",
            &logged_url(&upstream, &quiet),
        ],
    );
    settle(&orch, &db, "fork").await.unwrap();
    assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
    assert!(!quiet.exists(), "settling never contacts upstream");
    git(&repo, &["remote", "set-url", "upstream", &upstream_url]);
    set_tracking(&orch, "fork", true).await.unwrap();
    check(&orch, &db, "fork").await;

    let fresh_home = root.join("fresh-home");
    let fresh_env = cairn_core_base::jj::environment(&jj, &fresh_home);
    cairn_core_base::jj::FAIL_NEXT_INIT_FORGET.with(|fail| fail.set(true));
    assert!(cairn_core_base::jj::coordinate_repository(&fresh_env, &fresh_home, &repo).is_err());
    let fresh_store = cairn_core_base::jj::project_store_dir(&fresh_home, &repo);
    let fresh = orchestrator_at(db.clone(), &root, &fresh_home, &jj);
    assert!(remote_bookmarks(&fresh, &fresh_store).contains("feature@upstream"));
    settle(&fresh, &db, "fork").await.unwrap();
    let repaired = remote_bookmarks(&fresh, &fresh_store);
    assert!(!repaired.contains("feature@upstream"), "{repaired}");

    let restarted = orchestrator(db.clone(), &root, &jj);
    git(&upstream, &["update-ref", "-d", "refs/heads/main"]);
    check(&restarted, &db, "fork").await;
    let gone = status(&restarted, "fork").await.unwrap().unwrap();
    assert_eq!(gone.state, UpstreamState::NoBranch, "{gone:?}");
    assert!(!remote_bookmarks(&restarted, &store).contains("main@upstream"));
    assert!(upstream_refs().contains("refs/remotes/upstream/main"));

    let trunk = advance(&root, &upstream, "trunk", "three");
    git(&upstream, &["symbolic-ref", "HEAD", "refs/heads/trunk"]);
    check(&restarted, &db, "fork").await;
    let renamed = status(&restarted, "fork").await.unwrap().unwrap();
    assert_eq!(renamed.branch, "trunk");
    assert_eq!(renamed.upstream_tip.as_deref(), Some(trunk.as_str()));
    let bookmarks = remote_bookmarks(&restarted, &store);
    assert!(bookmarks.contains("trunk@upstream false"), "{bookmarks}");
    assert!(!bookmarks.contains("main@upstream"), "{bookmarks}");
}

#[test]
fn turning_on_mid_check_always_gets_a_check() {
    let registry = UpstreamSyncRegistry::default();
    assert!(registry.begin("p"), "a poll's check is running");
    assert!(!registry.begin_or_rerun("p"), "on: the running one reruns");
    assert!(registry.rerun_or_end("p"), "it claims the rerun");
    assert!(!registry.rerun_or_end("p"), "and then leaves");
    assert!(
        registry.begin_or_rerun("p"),
        "a later switch starts its own"
    );
}

#[test]
fn fetch_backoff_doubles_from_a_minute_to_half_an_hour() {
    let minutes: Vec<u64> = (1..=7).map(|n| fetch_backoff(n).as_secs() / 60).collect();
    assert_eq!(minutes, [1, 2, 4, 8, 16, 30, 30]);
}
