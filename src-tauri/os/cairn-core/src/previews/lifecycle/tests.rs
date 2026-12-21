use super::*;
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{git, init_project, jj_bin};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::RealGitClient;
use cairn_core_base::storage::{LocalDb, SearchIndex};

#[tokio::test]
async fn readiness_timeout_preserves_runner_boot_evidence() {
    const BOOT: &str = r#"{"status":"starting","boot":{"phase":"openingDatabase"}}"#;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = axum::Router::new().route(
        "/api/health",
        axum::routing::get(|| async { (axum::http::StatusCode::SERVICE_UNAVAILABLE, BOOT) }),
    );
    let server = cairn_common::task::spawn(async move { axum::serve(listener, app).await });
    let exits = Arc::new(StdMutex::new(Vec::new()));

    let failure = wait_for_readiness(
        port,
        &exits,
        RUNNER_KEY,
        Attribution::Branch,
        Duration::from_millis(600),
    )
    .await
    .unwrap_err();
    server.abort();

    assert_eq!(failure.attribution, Attribution::Cairn);
    assert!(failure.summary.contains("503"));
    assert!(failure.summary.contains("Boot phase openingDatabase"));
    assert!(failure.summary.contains("seconds before timeout"));
    assert!(failure.summary.contains("cause is unknown"));
    assert!(failure.sections.iter().any(|section| section.body == BOOT));
}

#[tokio::test]
async fn readiness_reports_vite_exit_during_runner_probe() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let exits = Arc::new(StdMutex::new(Vec::new()));
    let observed_exits = exits.clone();
    let app = axum::Router::new().route(
        "/api/health",
        axum::routing::get(move || async move {
            observed_exits
                .lock()
                .unwrap()
                .extend([(VITE_KEY.into(), Some(1)), (RUNNER_KEY.into(), Some(2))]);
            axum::http::StatusCode::OK
        }),
    );
    let server = cairn_common::task::spawn(async move { axum::serve(listener, app).await });

    let failure = wait_for_readiness(
        port,
        &exits,
        RUNNER_KEY,
        Attribution::Cairn,
        Duration::from_secs(2),
    )
    .await
    .unwrap_err();
    server.abort();

    assert_eq!(failure.attribution, Attribution::Branch);
    assert!(failure.summary.starts_with("Vite exited with code 1"));
}

fn origin(kind: RunnerKind, port: u16) -> LiveOrigin {
    LiveOrigin {
        kind,
        origin: format!("http://localhost:{port}"),
    }
}

#[test]
fn each_runner_admits_only_the_origins_it_serves() {
    let mut live = vec![
        origin(RunnerKind::Shared, 47_101),
        origin(RunnerKind::Shared, 47_102),
        origin(RunnerKind::Branch, 47_103),
    ];
    assert_eq!(
        allowlist(&AllowlistFor::Shared, &live),
        BTreeSet::from([
            "http://localhost:47101".to_string(),
            "http://localhost:47102".to_string(),
        ])
    );
    live.remove(0);
    assert_eq!(
        allowlist(&AllowlistFor::Shared, &live),
        BTreeSet::from(["http://localhost:47102".to_string()]),
        "a stopped preview's origin leaves the shared runner"
    );
    assert_eq!(
        allowlist(
            &AllowlistFor::Branch {
                origin: "http://localhost:47103".into()
            },
            &live
        ),
        BTreeSet::from(["http://localhost:47103".to_string()])
    );
    assert!(
        allowlist(&AllowlistFor::Live, &live).is_empty(),
        "no preview origin is ever on the live runner's list"
    );
    assert!(allowlist(&AllowlistFor::Shared, &[]).is_empty());
}

#[test]
fn a_full_kind_evicts_its_least_recently_touched_preview() {
    let candidate = |id: &str, kind, touched_at| CapCandidate {
        id: id.into(),
        kind,
        touched_at,
    };
    let mut live = vec![
        candidate("ui-a", RunnerKind::Shared, 30),
        candidate("ui-b", RunnerKind::Shared, 10),
        candidate("ui-c", RunnerKind::Shared, 20),
        candidate("rs-a", RunnerKind::Branch, 5),
        candidate("rs-b", RunnerKind::Branch, 50),
    ];
    assert_eq!(eviction_victim(&live, RunnerKind::Shared), None);
    assert_eq!(eviction_victim(&live, RunnerKind::Branch), None);
    live.push(candidate("ui-d", RunnerKind::Shared, 40));
    assert_eq!(
        eviction_victim(&live, RunnerKind::Shared).as_deref(),
        Some("ui-b"),
        "UI-only previews cap at 4"
    );
    live.push(candidate("rs-c", RunnerKind::Branch, 1));
    assert_eq!(
        eviction_victim(&live, RunnerKind::Branch).as_deref(),
        Some("rs-c"),
        "Rust-touching previews cap at 3, and only their own kind is evicted"
    );
    live.push(candidate("rs-0", RunnerKind::Branch, 1));
    assert_eq!(
        eviction_victim(&live, RunnerKind::Branch).as_deref(),
        Some("rs-0"),
        "a tie goes the same way every time"
    );
}

#[test]
fn a_preview_is_idle_thirty_minutes_after_its_last_touch() {
    let touched = 1_000_000;
    let deadline = idle_deadline(touched);
    assert_eq!(deadline, touched + 30 * 60 * 1000);
    assert!(!is_idle(touched, deadline - 1));
    assert!(is_idle(touched, deadline));
}

#[test]
fn ports_are_stable_per_key_and_skip_held_or_answering_ports() {
    let none = HashSet::new();
    let first = allocate_port("preview:p:agent/x:vite", &none, |_| false).unwrap();
    assert!(PORT_RANGE.contains(&first));
    assert_eq!(
        allocate_port("preview:p:agent/x:vite", &none, |_| false),
        Some(first)
    );
    let held = HashSet::from([first]);
    let second = allocate_port("preview:p:agent/x:vite", &held, |_| false).unwrap();
    assert_ne!(second, first);
    let answering = allocate_port("preview:p:agent/x:vite", &none, |port| port == first).unwrap();
    assert_ne!(answering, first);
    assert_eq!(
        allocate_port("preview:p:agent/x:vite", &none, |_| true),
        None
    );
}

#[test]
fn previews_live_beneath_a_declared_build_root_off_every_home() {
    let cairn_home = Path::new("/Users/op/.cairn");
    let operator_home = Some(Path::new("/Users/op"));
    assert_eq!(
        previews_root_for(
            Some(Path::new("/Volumes/Builds/cairn-executor")),
            cairn_home,
            operator_home
        )
        .unwrap(),
        Path::new("/Volumes/Builds/cairn-executor/previews")
    );
    assert!(previews_root_for(None, cairn_home, operator_home).is_err());
    assert!(previews_root_for(Some(cairn_home), cairn_home, operator_home).is_err());
    assert!(previews_root_for(
        Some(Path::new("/Users/op/builds")),
        cairn_home,
        operator_home
    )
    .is_err());
}

#[test]
fn the_newest_finished_seed_is_the_one_a_preview_runs_over() {
    let temp = tempfile::tempdir().unwrap();
    let seeds = temp.path().join("seeds");
    let seed = |name: &str, built_at: Option<u64>, with_db: bool| {
        let dir = seeds.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        if with_db {
            std::fs::write(dir.join(SEED_DB), b"db").unwrap();
        }
        if let Some(built_at) = built_at {
            let manifest = serde_json::json!({
                "built_at_unix_ms": built_at, "source": "clone", "tables": [],
                "rows": 0, "bytes": 0, "dest_bytes": 0, "copy_ms": 0, "peak_resident_bytes": 0
            });
            std::fs::write(dir.join(SEED_MANIFEST), manifest.to_string()).unwrap();
        }
    };
    assert!(newest_seed(temp.path()).is_none());
    seed("older", Some(100), true);
    seed("newer", Some(200), true);
    seed("unfinished", None, true);
    seed("no-db", Some(300), false);
    let (dir, manifest) = newest_seed(temp.path()).unwrap();
    assert_eq!(dir, seeds.join("newer"));
    assert_eq!(manifest.built_at_unix_ms, 200);
}

#[test]
fn dependency_manifests_are_the_package_files_and_every_lock() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    for (path, body) in [
        ("package.json", "{}"),
        ("bun.lock", "lock"),
        ("packages/ui/package.json", "{\"name\":\"ui\"}"),
        ("api/package.json", "{\"name\":\"api\"}"),
        ("api/bun.lock", "api lock"),
        ("node_modules/react/package.json", "{}"),
        ("node_modules/react/bun.lock", "{}"),
        ("src/App.tsx", "x"),
    ] {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }
    let manifests = dependency_manifests(root);
    assert_eq!(
        manifests.keys().cloned().collect::<Vec<_>>(),
        vec![
            "api/bun.lock",
            "api/package.json",
            "bun.lock",
            "package.json",
            "packages/ui/package.json"
        ]
    );
    assert_eq!(node_modules_dirs(root), vec![PathBuf::from("node_modules")]);
}

#[test]
fn the_cache_fill_installs_at_every_lockfile() {
    let manifests: BTreeMap<String, Vec<u8>> = [
        "package.json",
        "bun.lock",
        "api/package.json",
        "api/bun.lock",
        "packages/ui/package.json",
    ]
    .into_iter()
    .map(|path| (path.to_string(), Vec::new()))
    .collect();
    assert_eq!(
        dependency_cache_script(Path::new("/deps/p1"), &manifests),
        "cd '/deps/p1/api' && bun install --frozen-lockfile --ignore-scripts && \
         cd '/deps/p1' && bun install --frozen-lockfile --ignore-scripts"
    );
}

fn test_orchestrator(db: LocalDb, jj: Option<String>) -> (Orchestrator, tempfile::TempDir) {
    let config = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(config.path().join("search-index.db")).unwrap();
    let db_state = Arc::new(DbState::new(Arc::new(db), Arc::new(index)));
    let services = Arc::new(TestServicesBuilder::new().with_git(RealGitClient).build());
    let mut builder = Orchestrator::builder(
        db_state,
        services,
        config.path().to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets();
    if let Some(jj) = jj {
        builder = builder.jj_binary_path(jj);
    }
    (builder.build(), config)
}

async fn project(db: &LocalDb, repo: &Path) {
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) \
         VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
}

fn record(id: &str, branch: &str, state: &str) -> PreviewRecord {
    PreviewRecord {
        id: id.into(),
        project_id: "proj-1".into(),
        branch: branch.into(),
        issue_id: Some("issue-1".into()),
        job_id: None,
        commit_id: Some("c0ffee".into()),
        runner_kind: "shared".into(),
        runner_commit: None,
        backend_key: None,
        state: state.into(),
        failure_attribution: None,
        failure: None,
        routes: vec![Route {
            path: "/p/proj/i/1".into(),
            label: "issue".into(),
        }],
        vite_port: None,
        runner_port: None,
        url: None,
        seed_built_at: Some(7),
        started_at: 1_000,
        ready_at: None,
        stopped_at: None,
        stop_reason: None,
        touched_at: 1_000,
    }
}

#[tokio::test]
async fn every_transition_rewrites_the_row_and_records_its_event() {
    let db = cairn_core_base::storage::migrated_test_db("preview-transitions.db").await;
    project(&db, Path::new("/repo")).await;
    let (orch, _config) = test_orchestrator(db, None);

    let building = record("preview-1", "agent/ui", "building");
    store::save(&orch.db.local, &building).await.unwrap();
    record_event(
        &orch,
        &building,
        EventKind::Started,
        PreviewSource::Agent,
        Some("cairn://p/proj/1/1/builder".into()),
        None,
    )
    .await;
    let ready = transition(&orch, "preview-1", |record| {
        record.state = "ready".into();
        record.ready_at = Some(2_000);
        record.url = Some("http://localhost:47101".into());
    })
    .await
    .unwrap();
    let timings = PreviewTimings {
        install_ms: Some(1),
        vite_ready_ms: Some(2),
        runner_ready_ms: Some(3),
        ..PreviewTimings::default()
    };
    record_event(
        &orch,
        &ready,
        EventKind::Ready,
        PreviewSource::Agent,
        None,
        Some(serde_json::json!({ "runnerKind": "shared", "timings": timings })),
    )
    .await;

    let view = get(&orch, "proj-1", "agent/ui").await.unwrap().unwrap();
    assert_eq!(view.state, "ready");
    assert_eq!(view.url.as_deref(), Some("http://localhost:47101"));
    assert_eq!(view.idle_deadline_unix_ms, Some(idle_deadline(1_000)));
    assert_eq!(view.timings, timings, "timings survive in the ready event");

    store::save(&orch.db.local, &ready).await.unwrap();
    assert_eq!(list(&orch, "proj-1").await.unwrap().len(), 1);

    let stopped = stop(&orch, "proj-1", "agent/ui", "issue resolved")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped.state, "stopped");
    assert_eq!(stopped.stop_reason.as_deref(), Some("issue resolved"));
    assert_eq!(stopped.idle_deadline_unix_ms, None);
    assert_eq!(
        store::event_kinds(&orch.db.local, "proj-1", "agent/ui")
            .await
            .unwrap(),
        vec!["started", "ready", "stopped"]
    );
    stop(&orch, "proj-1", "agent/ui", "again").await.unwrap();
    assert_eq!(
        store::event_kinds(&orch.db.local, "proj-1", "agent/ui")
            .await
            .unwrap()
            .len(),
        3
    );
    assert!(stop(&orch, "proj-1", "agent/none", "x")
        .await
        .unwrap()
        .is_none());

    store::save(&orch.db.local, &record("preview-2", "agent/two", "ready"))
        .await
        .unwrap();
    touch(&orch, "proj-1", "agent/two").await.unwrap();
    let touched = store::load(&orch.db.local, "proj-1", "agent/two")
        .await
        .unwrap()
        .unwrap();
    assert!(touched.touched_at > 1_000);
    store::touch(&orch.db.local, "proj-1", "agent/two", 5)
        .await
        .unwrap();
    assert_eq!(
        store::load(&orch.db.local, "proj-1", "agent/two")
            .await
            .unwrap()
            .unwrap()
            .touched_at,
        touched.touched_at
    );
}

#[tokio::test]
async fn opening_a_ready_preview_from_the_card_records_opened_from_pr_card() {
    let db = cairn_core_base::storage::migrated_test_db("preview-opened.db").await;
    project(&db, Path::new("/repo")).await;
    let (orch, _config) = test_orchestrator(db, None);

    store::save(
        &orch.db.local,
        &record("preview-b", "agent/building", "building"),
    )
    .await
    .unwrap();
    let opened = record_opened(
        &orch,
        "proj-1",
        "agent/building",
        PreviewSource::PrCard,
        Some("operator".into()),
    )
    .await
    .unwrap();
    assert!(!opened, "a building preview is not opened");
    assert!(
        store::event_kinds(&orch.db.local, "proj-1", "agent/building")
            .await
            .unwrap()
            .is_empty()
    );

    store::save(&orch.db.local, &record("preview-r", "agent/ready", "ready"))
        .await
        .unwrap();
    assert!(record_opened(
        &orch,
        "proj-1",
        "agent/ready",
        PreviewSource::PrCard,
        Some("operator".into()),
    )
    .await
    .unwrap());
    let rows = orch
        .db
        .local
        .query_all(
            "SELECT kind, source, actor, issue_id FROM preview_events \
             WHERE project_id = 'proj-1' AND branch = 'agent/ready'",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![(
            "opened".to_string(),
            "pr_card".to_string(),
            Some("operator".to_string()),
            Some("issue-1".to_string()),
        )]
    );
    let touched = store::load(&orch.db.local, "proj-1", "agent/ready")
        .await
        .unwrap()
        .unwrap();
    assert!(touched.touched_at > 1_000, "opening is use");
}

#[tokio::test]
async fn the_startup_sweep_stops_every_preview_a_previous_runner_left() {
    let db = cairn_core_base::storage::migrated_test_db("preview-startup-sweep.db").await;
    project(&db, Path::new("/repo")).await;
    let (orch, _config) = test_orchestrator(db, None);
    for (id, branch, state) in [
        ("a", "agent/building", "building"),
        ("b", "agent/starting", "starting"),
        ("c", "agent/ready", "ready"),
        ("d", "agent/failed", "failed"),
        ("e", "agent/stopped", "stopped"),
    ] {
        store::save(&orch.db.local, &record(id, branch, state))
            .await
            .unwrap();
    }
    assert_eq!(sweep_startup(&orch).await.unwrap(), 4);
    for preview in list(&orch, "proj-1").await.unwrap() {
        assert_eq!(preview.state, "stopped", "{}", preview.branch);
    }
    assert_eq!(
        store::event_kinds(&orch.db.local, "proj-1", "agent/ready")
            .await
            .unwrap(),
        vec!["stopped"]
    );
    assert!(
        store::event_kinds(&orch.db.local, "proj-1", "agent/stopped")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(sweep_startup(&orch).await.unwrap(), 0);
}

#[tokio::test]
async fn resolving_an_issue_stops_its_previews_only() {
    let db = cairn_core_base::storage::migrated_test_db("preview-issue-stop.db").await;
    project(&db, Path::new("/repo")).await;
    let (orch, _config) = test_orchestrator(db, None);
    let mut started_by_issue = record("a", "agent/started-here", "ready");
    started_by_issue.issue_id = Some("issue-9".into());
    let mut owned_branch = record("b", "agent/owned", "ready");
    owned_branch.issue_id = None;
    let mut other = record("c", "agent/other", "ready");
    other.issue_id = Some("issue-2".into());
    for preview in [&started_by_issue, &owned_branch, &other] {
        store::save(&orch.db.local, preview).await.unwrap();
    }
    stop_issue_previews(
        &orch,
        "issue-9",
        &[("proj-1".to_string(), "agent/owned".to_string())],
    )
    .await
    .unwrap();
    let state = |branch: &'static str| {
        let orch = orch.clone();
        async move {
            store::load(&orch.db.local, "proj-1", branch)
                .await
                .unwrap()
                .unwrap()
        }
    };
    let started = state("agent/started-here").await;
    assert_eq!(started.state, "stopped");
    assert_eq!(started.stop_reason.as_deref(), Some("issue resolved"));
    assert_eq!(state("agent/owned").await.state, "stopped");
    assert_eq!(state("agent/other").await.state, "ready");
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_branch_is_selected_by_what_it_changed_since_main() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping a_branch_is_selected_by_what_it_changed_since_main: jj not resolvable");
        return;
    };
    let repo = tempfile::TempDir::new().unwrap();
    init_project(repo.path());
    let commit = |path: &str, body: &str| {
        let file = repo.path().join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, body).unwrap();
        git(repo.path(), &["add", "-A"]);
        git(repo.path(), &["commit", "-q", "-m", path]);
    };
    commit(
        "packages/ui/src/actions/definitions.ts",
        "export const a = 1;\n",
    );
    git(repo.path(), &["checkout", "-q", "-b", "agent/ui"]);
    commit("src/App.tsx", "export default 1;\n");
    git(repo.path(), &["checkout", "-q", "main"]);
    git(repo.path(), &["checkout", "-q", "-b", "agent/actions"]);
    commit(
        "packages/ui/src/actions/definitions.ts",
        "export const a = 2;\n",
    );
    git(repo.path(), &["checkout", "-q", "main"]);
    commit("src-tauri/Cargo.toml", "[workspace]\n");

    let db = cairn_core_base::storage::migrated_test_db("preview-selection.db").await;
    project(&db, repo.path()).await;
    let (orch, _config) = test_orchestrator(db, Some(bin));
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();

    let (_, ui) = branch_changes(&orch, repo.path(), "agent/ui", "main")
        .await
        .unwrap();
    assert_eq!(ui, vec!["src/App.tsx"]);
    assert_eq!(
        select::select_runner(ui.iter().map(String::as_str)),
        RunnerChoice::Shared
    );

    let (_, actions) = branch_changes(&orch, repo.path(), "agent/actions", "main")
        .await
        .unwrap();
    assert_eq!(actions, vec!["packages/ui/src/actions/definitions.ts"]);
    assert_eq!(
        RunnerKind::of(&select::select_runner(actions.iter().map(String::as_str))),
        RunnerKind::Branch
    );
    let resolved = resolve(&orch, "proj-1", "agent/actions").await.unwrap();
    assert_eq!(RunnerKind::of(&resolved.choice), RunnerKind::Branch);
    assert_ne!(resolved.head, resolved.main_head);
}

#[cfg(unix)]
#[test]
fn every_preview_step_is_confinable_and_the_portless_ones_reach_no_port() {
    use cairn_exec::preview::{preview_confinement, PREVIEWS_DIR};
    let build_root = Path::new("/b");
    let previews = build_root.join(PREVIEWS_DIR);
    let cell = build_root.join("build-slots/cairn/slot-1");
    let tmp = previews.join("tmp/p1");
    let home = previews.join("homes/p1");
    let target = build::branch_target(&previews, "agent/cairn-8810-builder-0");
    let confine = |step: &str, sandbox: &PreviewSandbox| {
        assert_eq!(
            sandbox.temp.as_deref(),
            Some(tmp.to_str().unwrap()),
            "the {step} names its temp"
        );
        let spawn = preview_confinement(Some(sandbox), &cell, build_root, &[], &[])
            .unwrap_or_else(|error| panic!("the {step} was refused: {error}"));
        assert_eq!(spawn.temp, tmp, "{step}");
        assert!(
            spawn
                .confinement
                .policy()
                .expect("a preview step is fenced")
                .writable_paths()
                .contains(&tmp),
            "the {step} cannot write its temp"
        );
        spawn.confinement
    };
    for (step, sandbox) in [
        ("runner build", runner_build_sandbox(&target, &tmp)),
        (
            "dependency install",
            dependency_install_sandbox(&previews.join("bun-cache"), &tmp),
        ),
    ] {
        let confinement = confine(step, &sandbox);
        let policy = confinement.policy().expect("a preview step is fenced");
        assert_eq!(
            policy.reach.network,
            cairn_sandbox::NetworkScope::Loopback { ports: Vec::new() },
            "{step}"
        );
    }
    for (step, spec) in [
        ("vite", vite_spec(5390, 3990, "token", "label", 0, &tmp)),
        (
            "runner",
            runner_spec(
                &build::runner_binary(&target),
                &home,
                3990,
                &BTreeSet::new(),
                &tmp,
            ),
        ),
    ] {
        confine(step, spec.preview.as_ref().expect("a preview process"));
        assert!(
            !spec.env.iter().any(|(name, _)| name == "TMPDIR"),
            "the {step} sets a TMPDIR the executor would overwrite"
        );
    }
}

#[test]
fn the_runner_build_fetches_crates_with_network_then_builds_with_none() {
    use cairn_exec::preview::{preview_confinement, PREVIEWS_DIR};
    let build_root = Path::new("/b");
    let previews = build_root.join(PREVIEWS_DIR);
    let cell = build_root.join("build-slots/cairn/slot-1");
    let target = build::branch_target(&previews, "agent/cairn-8835-builder-0");
    let repo = Path::new("/Users/op/projects/cairn");
    let tmp = previews.join("tmp/p1");
    let [fetch, compile] = runner_build_steps(repo, &target, &tmp);

    assert!(
        fetch.script.contains(
            "cd '/Users/op/projects/cairn' && bun scripts/fetch-build-assets.ts && cargo fetch --locked --manifest-path"
        ),
        "the asset fill and the crate fetch run from main's root, away from the branch's code and cargo config: {}",
        fetch.script
    );
    assert_eq!(fetch.sandbox_mode, ProcessSandboxMode::BranchCode);
    assert!(fetch.preview.is_none());
    assert!(
        cairn_sandbox::Confinement::for_branch_code()
            .policy()
            .is_none(),
        "the ordinary batch policy fences no network"
    );

    assert!(compile.script.starts_with("cargo build "));
    assert_eq!(compile.sandbox_mode, ProcessSandboxMode::Preview);
    assert_eq!(
        compile
            .preview
            .as_ref()
            .and_then(|preview| preview.temp.as_deref()),
        tmp.to_str(),
        "the confined build names its own temp, where clang makes its files"
    );
    assert!(!compile.env.iter().any(|(name, _)| name == "TMPDIR"));
    let spawn = preview_confinement(compile.preview.as_ref(), &cell, build_root, &[], &[])
        .expect("the runner build is confinable");
    assert_eq!(
        spawn.confinement.policy().expect("fenced").reach.network,
        cairn_sandbox::NetworkScope::Loopback { ports: Vec::new() },
    );
}

#[test]
fn only_a_locked_refusal_makes_a_crate_fetch_failure_the_branch_s() {
    let failed = |output: &str| completed_batch(1, output, None);
    let attribution = |outcome, branch_build| {
        crate_fetch_result(outcome, branch_build)
            .unwrap_err()
            .attribution
    };
    let refused = "    Updating `crates-io` index\nerror: cannot update the lock file /b/cell/src-tauri/Cargo.lock because --locked was passed to prevent this\nhelp: to generate the lock file without accessing the network, remove the --locked flag and use --offline instead.";
    let older_refused = "error: the lock file /b/cell/src-tauri/Cargo.lock needs to be updated but --locked was passed to prevent this";
    assert_eq!(attribution(failed(refused), true), Attribution::Branch);
    assert_eq!(
        attribution(failed(older_refused), true),
        Attribution::Branch
    );
    assert_eq!(attribution(failed(refused), false), Attribution::Cairn);
    assert_eq!(
        attribution(completed_batch(1, refused, Some(read_denial())), true),
        Attribution::Cairn
    );
    for output in [
        "Fetching toks 0.3.2 for aarch64-apple-darwin (toks-0.3.2-macos-arm64.tar.gz)...\nerror: could not fill the asset cache with toks-0.3.2-macos-arm64.tar.gz: Unable to connect",
        "error: failed to download from `https://index.crates.io/config.json`\n\nCaused by:\n  [6] Could not resolve hostname",
        "error: failed to get `serde` as a dependency of package `cairn-core`",
        "warning: unused manifest key: package.--locked was passed to prevent this\nerror: spurious network error",
    ] {
        assert_eq!(attribution(failed(output), true), Attribution::Cairn, "{output}");
    }
    assert_eq!(
        attribution(BatchOutcome::unavailable("admission refused".into()), true),
        Attribution::Cairn
    );
    assert!(crate_fetch_result(BatchOutcome::Succeeded { width: None }, true).is_ok());
}

const CACHE_WRAPPER: &str = "/build/cache/bin/cairn-rust-cache";

fn read_denial() -> cairn_common::executor_protocol::SandboxDenialEvidence {
    cairn_common::executor_protocol::SandboxDenialEvidence {
        denial: SandboxDenial::Path(CACHE_WRAPPER.into()),
        operation: Some("file-read-data".into()),
        command: "preview command".into(),
        stream_id: "item".into(),
    }
}

fn completed_batch(
    exit_code: i32,
    body: &str,
    denial: Option<cairn_common::executor_protocol::SandboxDenialEvidence>,
) -> BatchOutcome {
    let output = serde_json::json!([{
        "header": "preview command",
        "body": body,
        "succeeded": exit_code == 0,
        "suspended": false,
        "startedAtUnixMs": 1,
        "finishedAtUnixMs": 2,
        "durationMs": 1
    }])
    .to_string();
    completed_batch_envelope(exit_code, output, denial)
}

fn completed_batch_envelope(
    exit_code: i32,
    output: String,
    denial: Option<cairn_common::executor_protocol::SandboxDenialEvidence>,
) -> BatchOutcome {
    batch_outcome(CellOutcome::Completed {
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        exit_code: Some(exit_code),
        output,
        timed_out: false,
        metadata: serde_json::from_value(serde_json::json!({
            "slotId": "slot",
            "cellEpoch": 1,
            "startedAtUnixMs": 1,
            "finishedAtUnixMs": 2
        }))
        .unwrap(),
        mutation_delta: None,
        sandbox_denials: denial.into_iter().collect(),
        tracked_modifications: None,
        node_scratch: None,
    })
}

#[test]
fn kernel_denials_override_phase_ownership_and_keep_success_successful() {
    let note = format!("Cairn: the sandbox denied a read of {CACHE_WRAPPER}.");
    for (owner, phase, body, last_line) in [
        (
            Attribution::Branch,
            Phase::RunnerBuild,
            format!("compiler output\n\n{note}"),
            "compiler output",
        ),
        (
            Attribution::Cairn,
            Phase::RunnerBuild,
            "compiler output".into(),
            "compiler output",
        ),
        (
            Attribution::Branch,
            Phase::DependencyInstall,
            format!("{}could not resolve host", "log line\n".repeat(45)),
            "could not resolve host",
        ),
    ] {
        let failure = process_result(completed_batch(1, &body, Some(read_denial())), owner, phase)
            .unwrap_err();
        assert_eq!(failure.attribution.as_str(), "cairn");
        let clause =
            cairn_sandbox::sandbox_denial_clause(Path::new(CACHE_WRAPPER), Some("file-read-data"));
        assert_eq!(failure.summary.matches(&clause).count(), 1, "{failure}");
        assert!(!failure.summary.contains(['\r', '\n']), "{failure}");
        assert!(failure.sections[0].body.ends_with(last_line), "{failure:?}");
    }
    assert!(process_result(
        completed_batch(0, "success", Some(read_denial())),
        Attribution::Branch,
        Phase::RunnerBuild
    )
    .is_ok());
}

fn network_denial(operation: &str) -> cairn_common::executor_protocol::SandboxDenialEvidence {
    cairn_common::executor_protocol::SandboxDenialEvidence {
        denial: SandboxDenial::Command,
        operation: Some(operation.into()),
        command: "preview command".into(),
        stream_id: "item".into(),
    }
}

#[test]
fn a_kernel_network_refusal_makes_a_confined_failure_cairn_s() {
    const DNS: &str = "network-outbound /private/var/run/mDNSResponder";
    let output = "curl: (6) Could not resolve host: github.com\nthread 'main' panicked at build.rs:254:5:\ncairn-toks: could not download the pinned toks 0.3.2 bundle";
    let run = |denials: Vec<cairn_common::executor_protocol::SandboxDenialEvidence>| {
        let outcome = batch_outcome(CellOutcome::Completed {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            exit_code: Some(101),
            output: serde_json::json!([{
                "header": "preview runner build",
                "body": output,
                "succeeded": false,
                "suspended": false,
                "startedAtUnixMs": 1,
                "finishedAtUnixMs": 2,
                "durationMs": 1
            }])
            .to_string(),
            timed_out: false,
            metadata: serde_json::from_value(serde_json::json!({
                "slotId": "slot", "cellEpoch": 1, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
            }))
            .unwrap(),
            mutation_delta: None,
            sandbox_denials: denials,
            tracked_modifications: None,
            node_scratch: None,
        });
        process_result(outcome, Attribution::Branch, Phase::RunnerBuild).unwrap_err()
    };

    let refused = run(vec![network_denial(DNS)]);
    assert_eq!(refused.attribution, Attribution::Cairn);
    assert_eq!(
        refused.summary,
        format!("Couldn't build the preview runner: the preview sandbox refused it network access ({DNS}), and confined preview steps run offline.")
    );
    assert!(refused.sections[0].body.ends_with("toks 0.3.2 bundle"));

    let unproven = run(Vec::new());
    assert_eq!(unproven.attribution, Attribution::Branch);
    let routine = run(vec![network_denial("mach-lookup com.apple.diagnosticd")]);
    assert_eq!(routine.attribution, Attribution::Branch);

    let both = run(vec![read_denial(), network_denial(DNS)]);
    assert_eq!(both.attribution, Attribution::Cairn);
    assert!(both.summary.contains(DNS), "{}", both.summary);
    assert!(!both.summary.contains(CACHE_WRAPPER), "{}", both.summary);
}

#[test]
fn executor_failures_do_not_inherit_branch_ownership() {
    use cairn_common::executor_protocol::{
        AdmissionRejectionReason, CellUnavailableReason, ResidencyFailureKind, StorageFailureKind,
        StorageFailureStage,
    };
    for kind in [
        ResidencyFailureKind::Process,
        ResidencyFailureKind::Admission,
    ] {
        let result = ResidencyResult::Failed {
            kind,
            diagnostic: "executor refused resident startup".into(),
            cell_outcome: None,
            contended: false,
        };
        assert_eq!(
            started_process_generation(result, "runner")
                .unwrap_err()
                .attribution,
            Attribution::Cairn
        );
    }
    for stage in [
        StorageFailureStage::RuntimeGuard,
        StorageFailureStage::PreAdmissionPressure,
        StorageFailureStage::ProvisioningCheckout,
        StorageFailureStage::CommandSeal,
    ] {
        let outcome = batch_outcome(CellOutcome::StorageFailure {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            stage,
            kind: StorageFailureKind::NoSpace,
            diagnostic: "No space left on device".into(),
            slot_retired: false,
            evidence: None,
        });
        assert_eq!(
            process_result(outcome, Attribution::Branch, Phase::RunnerBuild)
                .unwrap_err()
                .attribution,
            Attribution::Cairn
        );
    }
    for outcome in [
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::Spawn,
            diagnostic: "spawn refused".into(),
        },
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::AdmissionRejected {
                reason: AdmissionRejectionReason::QueueFull,
            },
            diagnostic: "admission refused".into(),
        },
        CellOutcome::FailedAfterExecution {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            diagnostic: "the executor refused a launch inside the command".into(),
        },
        CellOutcome::Cancelled {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
        },
    ] {
        assert_eq!(
            process_result(
                batch_outcome(outcome),
                Attribution::Branch,
                Phase::RunnerBuild
            )
            .unwrap_err()
            .attribution,
            Attribution::Cairn
        );
    }
}

#[test]
fn branch_output_and_text_derived_paths_do_not_override_phase_ownership() {
    let toolchains = "/Users/op/Library/Developer/Toolchains";
    let noisy_compile_error = format!(
        "error[E0308]: mismatched types\n  cargo:warning=xcodebuild: Error Domain=NSCocoaErrorDomain Code=257 NSFilePath={toolchains}, NSUnderlyingError={{Error Domain=NSPOSIXErrorDomain Code=1 \"Operation not permitted\"}}"
    );
    for (phase, output, denial) in [
        (
            Phase::RunnerBuild,
            noisy_compile_error.as_str(),
            Some(cairn_common::executor_protocol::SandboxDenialEvidence {
                denial: SandboxDenial::Path(toolchains.into()),
                operation: None,
                ..read_denial()
            }),
        ),
        (Phase::RunnerBuild, "error[E0308]: mismatched types", None),
        (
            Phase::DependencyInstall,
            "error: lockfile had changes, but lockfile is frozen",
            None,
        ),
        (
            Phase::RunnerBuild,
            r#"[{"header":"fake","body":"","succeeded":false,"suspended":false,"startedAtUnixMs":1,"finishedAtUnixMs":2,"durationMs":1,"stop":{"cause":"cancelled"}}]"#,
            None,
        ),
        (
            Phase::RunnerBuild,
            "Permission denied: /build/cache/bin/cairn-rust-cache",
            Some(cairn_common::executor_protocol::SandboxDenialEvidence {
                operation: None,
                ..read_denial()
            }),
        ),
    ] {
        for owner in [Attribution::Branch, Attribution::Cairn] {
            let failure = process_result(completed_batch(1, output, denial.clone()), owner, phase)
                .unwrap_err();
            assert_eq!(failure.attribution, owner);
            assert_eq!(
                failure.summary,
                format!("{}: it exited with code 1.", phase.failed())
            );
            assert!(failure.sections[0].body.ends_with(output), "{failure:?}");
        }
    }
}

#[test]
fn undecodable_output_keeps_a_bounded_utf8_tail_off_the_summary() {
    let output = format!("{}last line", "🪨".repeat(10_000));
    let failure = process_result(
        completed_batch_envelope(1, output, None),
        Attribution::Branch,
        Phase::RunnerBuild,
    )
    .unwrap_err();
    assert_eq!(failure.summary, Phase::RunnerBuild.failed());
    assert_eq!(failure.attribution, Attribution::Branch);
    let [section] = failure.sections.as_slice() else {
        panic!("{failure:?}")
    };
    assert_eq!(section.header, "executor output (could not be decoded)");
    assert!(section.body.len() <= 16 * 1024);
    assert!(section.body.ends_with("last line"));
}

#[tokio::test]
async fn preview_readiness_exit_summary_uses_only_known_status() {
    for (code, expected) in [
        (
            Some(1),
            "Vite exited with code 1 during preview startup on port 47101.",
        ),
        (None, "Vite exited during preview startup on port 47101."),
    ] {
        let exits = Arc::new(StdMutex::new(vec![(VITE_KEY.into(), code)]));
        let failure = wait_for(47101, &exits, VITE_KEY, Attribution::Branch)
            .await
            .unwrap_err();
        assert_eq!(failure.summary, expected);
    }
}

async fn probe_preview_health(body: &'static str) -> Result<(), Failure> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = cairn_common::task::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    });
    let exits = Arc::new(StdMutex::new(Vec::new()));
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        wait_for(port, &exits, RUNNER_KEY, Attribution::Branch),
    )
    .await
    .expect("readiness must resolve on this response");
    server.await.unwrap();
    result
}

#[tokio::test]
async fn preview_readiness_accepts_http_200_unregistered() {
    probe_preview_health(r#"{"status":"unregistered","registered":false}"#)
        .await
        .unwrap();
}

#[tokio::test]
async fn preview_readiness_rejects_http_200_db_error() {
    let failure = probe_preview_health(
        r#"{"status":"db_error","detail":"Preview seed is missing history pack abc"}"#,
    )
    .await
    .unwrap_err();
    assert_eq!(failure.attribution, Attribution::Cairn);
    assert!(failure
        .summary
        .contains("Preview seed is missing history pack abc"));
}

#[test]
fn multiline_diagnostic_splits_summary_and_details() {
    let failure = cairn_failure("checkout failed\r\nfirst detail\nlast detail");
    assert_eq!(failure.summary, "checkout failed");
    assert_eq!(
        failure.sections,
        vec![FailureSection {
            header: "details".into(),
            body: "first detail\nlast detail".into(),
        }]
    );
}

#[test]
fn a_cell_is_read_only_once_the_colocated_executor_reports_it_at_the_head() {
    let head = "1be995c4da70f00d";
    assert_eq!(
        checked_out_cell("/cell", Some(head), Some("colocated"), "colocated", head).unwrap(),
        PathBuf::from("/cell")
    );
    for (reported, held_by) in [
        (Some("d37c960d228af00d"), Some("colocated")),
        (None, Some("colocated")),
        (Some(head), Some("bginf-sp1")),
        (Some(head), None),
    ] {
        let failure = checked_out_cell("/cell", reported, held_by, "colocated", head).unwrap_err();
        assert_eq!(failure.attribution, Attribution::Cairn, "{failure}");
    }
}

#[test]
fn a_missing_bun_lock_is_the_branch_s_only_when_its_commit_has_none() {
    let repo = tempfile::tempdir().unwrap();
    init_project(repo.path());
    let commit = |path: &str, body: &str| {
        std::fs::write(repo.path().join(path), body).unwrap();
        git(repo.path(), &["add", "-A"]);
        git(repo.path(), &["commit", "-q", "-m", path]);
        cairn_core_base::jj::tests::git_stdout(repo.path(), &["rev-parse", "HEAD"])
    };
    let without = commit("package.json", "{}");
    let with = commit("bun.lock", "lock");
    let cell = tempfile::tempdir().unwrap();
    let judged = |commit: &str| {
        missing_lockfile(
            commit_has_path(repo.path(), commit, "bun.lock"),
            cell.path(),
            commit,
        )
    };

    let checkout_lost_it = judged(&with);
    assert_eq!(checkout_lost_it.attribution, Attribution::Cairn);
    assert!(
        checkout_lost_it
            .summary
            .contains(&cell.path().join("bun.lock").display().to_string()),
        "{checkout_lost_it}"
    );
    assert_eq!(judged(&without).attribution, Attribution::Branch);
    assert_eq!(
        missing_lockfile(Err("no store".into()), cell.path(), &with).attribution,
        Attribution::Cairn
    );
}

#[test]
fn unnamed_previews_do_not_acquire_synthetic_route_evidence() {
    assert!(named_routes(&[], None).is_empty());
    let mut existing = record("preview-1", "agent/ui", "ready");
    assert_eq!(named_routes(&[], Some(&existing)), existing.routes);
    let requested = vec![Route {
        path: "/changed".into(),
        label: "Changed screen".into(),
    }];
    assert_eq!(named_routes(&requested, Some(&existing)), requested);
    existing.routes.clear();
    assert!(named_routes(&[], Some(&existing)).is_empty());
}

#[test]
fn preview_compile_has_separate_placement_and_run_limits() {
    let repo = Path::new("/repo");
    let context = BuildContext {
        log_to: "preview",
        executor_id: "colocated",
        project_id: "project",
        repo,
        commit: "commit",
        bound: None,
        target: repo,
        root: repo,
        tmp: repo,
        branch_build: false,
    };
    let [_, compile] = runner_build_steps(repo, repo, repo);
    let mut spec = context.batch(compile);
    let request = batch_request(&spec, 123, "request");
    assert_eq!(
        request.wait_horizon_unix_ms - request.waiting_since_unix_ms,
        PLACEMENT_WAIT_MS
    );
    assert_eq!(request.timeout_ms, BUILD_TIMEOUT_MS);
    spec.timeout_ms = 500;
    let short = batch_request(&spec, 123, "request");
    assert_eq!(
        short.wait_horizon_unix_ms - short.waiting_since_unix_ms,
        500
    );
}

#[test]
fn parked_preview_compile_refusal_is_actionable_and_attributed_to_cairn() {
    let refusal = || CellOutcome::Unavailable {
        reason: CellUnavailableReason::NoMatchingExecutor {
            rejected: Vec::new(),
        },
        diagnostic: "fleet refusal".into(),
    };
    assert!(matches!(
        placement_outcome(refusal(), "local", PLACEMENT_WAIT_MS, None),
        BatchOutcome::Unavailable { .. }
    ));
    let outcome = placement_outcome(
        refusal(),
        "local",
        PLACEMENT_WAIT_MS,
        Some(Some("1 compile slot, 0 of 1 free".into())),
    );
    assert!(matches!(outcome, BatchOutcome::Unplaced { .. }));
    let failure = process_result(outcome, Attribution::Branch, Phase::RunnerBuild).unwrap_err();
    assert_eq!(failure.attribution, Attribution::Cairn);
    assert!(failure
        .summary
        .contains("local had no room for it within 15 minutes"));
    assert!(failure.summary.contains("1 compile slot, 0 of 1 free"));
    assert!(failure.summary.contains("Restart the preview"));
}

#[test]
fn preview_wait_logging_deduplicates_unchanged_reasons() {
    let mut previous = None;
    assert!(note_parked(&mut previous, None));
    assert!(!note_parked(&mut previous, None));
    assert!(note_parked(&mut previous, Some("compile slot".into())));
    assert!(!note_parked(&mut previous, Some("compile slot".into())));
    assert!(note_parked(&mut previous, None));
}
