use cairn_common::executor_protocol::CompileCacheState;
use cairn_config::build_services::{
    cell_build_root, managed_build_roots, BuildServiceConfig, ReadyProbe, Templates,
};
use cairn_core::config::build_services::{canonical_path, target_grant_glob};
use cairn_core::execution::checks::failure::active_build_service_failure;
use cairn_core::internal::orchestrator::{self, build_services::*, Orchestrator};
use cairn_core_base::db::DbState;
use cairn_core_base::services::sandbox;
use cairn_core_base::services::testing::{
    MockChildProcess, MockProcessSpawner, TestServicesBuilder,
};
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn default_sccache_service() -> BuildServiceConfig {
    BuildServiceConfig {
        enabled: true,
        start: vec!["sccache".into()],
        ready: Some(ReadyProbe {
            tcp: Some("127.0.0.1:4227".into()),
            command: None,
            round_trip: Some(vec!["sccache".into(), "--show-stats".into()]),
        }),
        state_dir: Some("{home}/.cache/sccache-cairn".into()),
        write: vec!["{worktrees}/**/target/**".into()],
        env: HashMap::from([
            ("SCCACHE_SERVER_PORT".into(), "4227".into()),
            ("SCCACHE_DIR".into(), "{home}/.cache/sccache-cairn".into()),
            (
                "RUSTC_WRAPPER".into(),
                "{cairnHome}/bin/cache-wrapper.sh".into(),
            ),
            (BUILD_SERVICE_CLIENT_ENV.into(), "1".into()),
        ]),
        launch_env: HashMap::from([
            ("SCCACHE_START_SERVER".into(), "1".into()),
            ("TMPDIR".into(), "{home}/.cache/sccache-cairn-tmp".into()),
            ("TMP".into(), "{home}/.cache/sccache-cairn-tmp".into()),
            ("TEMP".into(), "{home}/.cache/sccache-cairn-tmp".into()),
        ]),
    }
}

fn templates() -> Templates {
    Templates {
        home: PathBuf::from("/home/u"),
        cache_home: PathBuf::from("/home/u"),
        cairn_home: PathBuf::from("/home/u/.cairn"),
        build_root: PathBuf::from("/home/u/.cairn"),
        worktrees: PathBuf::from("/home/u/.cairn/worktrees"),
        worktree: None,
    }
}

#[test]
fn merge_client_env_includes_enabled_excludes_disabled() {
    let mut services = HashMap::new();
    services.insert("sccache".to_string(), default_sccache_service());
    let mut disabled = default_sccache_service();
    disabled.enabled = false;
    disabled
        .env
        .insert("DISABLED_ONLY".to_string(), "1".to_string());
    services.insert("other".to_string(), disabled);

    let env = merge_client_env(&services, &templates());
    assert_eq!(
        env.get("SCCACHE_SERVER_PORT").map(String::as_str),
        Some("4227")
    );
    assert_eq!(
        env.get(BUILD_SERVICE_CLIENT_ENV).map(String::as_str),
        Some("1")
    );
    assert_eq!(
        env.get("SCCACHE_DIR").map(String::as_str),
        Some("/home/u/.cache/sccache-cairn")
    );
    assert!(!env.contains_key("DISABLED_ONLY"));
}

#[test]
fn the_config_fingerprint_does_not_depend_on_map_order() {
    let cfg = default_sccache_service();
    let fingerprints: std::collections::BTreeSet<String> = (0..16)
        .map(|_| {
            let mut copy = cfg.clone();
            copy.env = cfg.env.clone().into_iter().collect();
            copy.launch_env = cfg.launch_env.clone().into_iter().collect();
            service_config_fingerprint(&copy)
        })
        .chain([service_config_fingerprint(&cfg)])
        .collect();
    assert_eq!(fingerprints.len(), 1, "{fingerprints:?}");
}

#[test]
fn recovery_exhaustion_survives_runtime_state_recreation() {
    let root = tempfile::tempdir().unwrap();
    let mut cfg = default_sccache_service();
    cfg.state_dir = Some(root.path().display().to_string());
    let templates = templates_in(root.path());
    let diagnosis = "the service remained down after 5 consecutive launch attempts";

    write_recovery_failure(&cfg, &templates, RECOVERY_FAILED_AFTER, diagnosis).unwrap();
    let restored = read_recovery_failure(&cfg, &templates).unwrap();
    assert_eq!(restored.consecutive_failures, RECOVERY_FAILED_AFTER);
    assert_eq!(restored.diagnosis, diagnosis);

    let failed_fingerprint = restored.config_fingerprint;
    cfg.env.insert("CONFIG_CHANGED".into(), "1".into());
    assert!(
        read_recovery_failure(&cfg, &templates).is_none(),
        "a changed service definition must ignore the stale persisted failure"
    );

    let mut runtime = BuildServiceRuntimeDiagnostic {
        consecutive_failures: RECOVERY_FAILED_AFTER,
        lifecycle: Some("recoveryFailed".into()),
        current_failure: Some(diagnosis.into()),
        failure_config: Some(failed_fingerprint),
        ..BuildServiceRuntimeDiagnostic::default()
    };
    assert!(reset_recovery_for_changed_config(
        &mut runtime,
        &cfg,
        &templates,
        99
    ));
    assert_eq!(runtime.consecutive_failures, 0);
    assert_eq!(runtime.lifecycle.as_deref(), Some("degraded"));
    assert!(runtime.current_failure.is_none());
}

struct FakeListenerControl {
    socket: std::sync::Arc<std::sync::Mutex<Option<std::net::TcpListener>>>,
    listening: std::sync::Mutex<bool>,
    process: std::sync::Mutex<ListenerProcess>,
    environ: Result<HashMap<String, String>, String>,
    terminated: std::sync::Mutex<Vec<u32>>,
}

fn fake_token(pid: u32) -> String {
    format!("start-{pid}")
}

impl FakeListenerControl {
    fn new(socket: Option<std::net::TcpListener>, pid: u32, executable: PathBuf) -> Self {
        Self {
            listening: std::sync::Mutex::new(socket.is_some()),
            socket: std::sync::Arc::new(std::sync::Mutex::new(socket)),
            process: std::sync::Mutex::new(ListenerProcess { pid, executable }),
            environ: Ok(HashMap::new()),
            terminated: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn is_listening(&self) -> bool {
        *self.listening.lock().unwrap()
    }

    fn relisten(&self, addr: &str, pid: u32) {
        *self.socket.lock().unwrap() = Some(std::net::TcpListener::bind(addr).unwrap());
        self.process.lock().unwrap().pid = pid;
        *self.listening.lock().unwrap() = true;
    }

    fn set_pid(&self, pid: u32) {
        self.process.lock().unwrap().pid = pid;
    }

    fn detached(pid: u32, executable: PathBuf) -> Self {
        let control = Self::new(None, pid, executable);
        *control.listening.lock().unwrap() = true;
        control
    }

    fn with_env(mut self, key: &str, value: &str) -> Self {
        self.environ
            .as_mut()
            .unwrap()
            .insert(key.to_string(), value.to_string());
        self
    }

    fn with_unreadable_environ(mut self) -> Self {
        self.environ = Err("read environment for listener pid 1: denied".to_string());
        self
    }
}

impl ListenerProcessControl for FakeListenerControl {
    fn listener(&self, _addr: &str) -> Result<Option<ListenerProcess>, String> {
        Ok(self
            .listening
            .lock()
            .unwrap()
            .then(|| self.process.lock().unwrap().clone()))
    }

    fn start_token(&self, pid: u32) -> Option<String> {
        Some(fake_token(pid))
    }

    fn environ(&self, _pid: u32) -> Result<HashMap<String, String>, String> {
        self.environ.clone()
    }

    fn terminate(&self, pid: u32) -> Result<(), String> {
        self.terminated.lock().unwrap().push(pid);
        *self.listening.lock().unwrap() = false;
        self.socket.lock().unwrap().take();
        Ok(())
    }
}

#[test]
fn lsof_listener_selection_matches_exact_configured_address() {
    let output = concat!(
        "p100\n",
        "nTCP 0.0.0.0:4227 (LISTEN)\n",
        "p200\n",
        "nTCP 127.0.0.1:4227 (LISTEN)\n",
        "p300\n",
        "nTCP [::1]:4227 (LISTEN)\n",
    );
    assert_eq!(
        listener_pid_from_lsof(output, &["127.0.0.1:4227".to_string()]).unwrap(),
        Some(200)
    );
    assert_eq!(
        listener_pid_from_lsof(output, &["[::1]:4227".to_string()]).unwrap(),
        Some(300)
    );
}

#[test]
fn lsof_listener_selection_refuses_ambiguous_exact_matches() {
    let output = "p100\nn127.0.0.1:4227\np200\nn127.0.0.1:4227\n";
    listener_pid_from_lsof(output, &["127.0.0.1:4227".to_string()]).unwrap_err();
}

fn sccache_services() -> HashMap<String, BuildServiceConfig> {
    HashMap::from([("sccache".to_string(), default_sccache_service())])
}

fn fit_routing(templates: &Templates) -> Routing {
    Routing {
        daemon_unfit: false,
        roots: root_strings(&managed_build_roots(templates)),
    }
}

#[test]
fn a_build_inside_a_managed_root_is_pointed_at_the_daemon() {
    let routing = fit_routing(&templates());
    for build_dir in [
        "/home/u/.cairn/worktrees/cairn-1/src-tauri",
        "/home/u/.cairn/build-slots/cairn/slot-3",
    ] {
        let env = client_env_for(
            &sccache_services(),
            &templates(),
            ClientBuild::At(Path::new(build_dir)),
            &routing,
        );
        assert_eq!(
            env.get("SCCACHE_SERVER_PORT").map(String::as_str),
            Some("4227"),
            "{build_dir} builds where the daemon may write, so it should use it"
        );
        assert_eq!(
            env.get(BUILD_SERVICE_CLIENT_ENV).map(String::as_str),
            Some("1")
        );
        assert_eq!(
            env.get(BUILD_SERVICE_ROOTS_ENV).cloned(),
            Some(routing.roots.join(":"))
        );
        assert!(!env.contains_key(BUILD_SERVICE_UNFIT_ENV), "{env:?}");
    }
}

#[test]
fn a_build_is_routed_only_from_a_root_the_daemon_may_serve() {
    let t = templates();
    let worktrees = canonical_path(Path::new("/home/u/.cairn/worktrees"))
        .display()
        .to_string();
    let routing = Routing {
        daemon_unfit: false,
        roots: vec![worktrees.clone()],
    };
    let cell = client_env_for(&sccache_services(), &t, ClientBuild::Cell, &routing);
    assert_eq!(
        cell.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
        Some("1")
    );
    assert_eq!(cell.get(BUILD_SERVICE_ROOTS_ENV), Some(&worktrees));
    let worktree = client_env_for(
        &sccache_services(),
        &t,
        ClientBuild::At(Path::new("/home/u/.cairn/worktrees/cairn-1")),
        &routing,
    );
    assert!(
        !worktree.contains_key(BUILD_SERVICE_UNFIT_ENV),
        "{worktree:?}"
    );
    let unproven = client_env_for(
        &sccache_services(),
        &t,
        ClientBuild::Cell,
        &Routing::default(),
    );
    assert_eq!(
        unproven.get(BUILD_SERVICE_ROOTS_ENV).map(String::as_str),
        Some("")
    );
    assert_eq!(
        unproven.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
        Some("1")
    );
}

#[test]
fn a_build_outside_the_managed_roots_is_left_to_its_own_cache() {
    let env = client_env_for(
        &sccache_services(),
        &templates(),
        ClientBuild::At(Path::new("/home/u/projects/cairn")),
        &fit_routing(&templates()),
    );
    assert!(
        env.is_empty(),
        "the developer's own checkout must keep sccache's defaults and its own \
             unconfined server, not attach to the confined daemon: {env:?}"
    );
}

#[test]
fn an_executor_cell_is_admitted_without_a_path() {
    let env = client_env_for(
        &sccache_services(),
        &templates(),
        ClientBuild::Cell,
        &fit_routing(&templates()),
    );
    assert_eq!(
        env.get("SCCACHE_SERVER_PORT").map(String::as_str),
        Some("4227")
    );
    assert_eq!(
        env.get(BUILD_SERVICE_CLIENT_ENV).map(String::as_str),
        Some("1")
    );
    assert!(!env.contains_key(BUILD_SERVICE_UNFIT_ENV), "{env:?}");
}

#[test]
fn no_enabled_service_names_no_daemon() {
    let mut disabled = default_sccache_service();
    disabled.enabled = false;
    let services = HashMap::from([("sccache".to_string(), disabled)]);

    assert!(client_env_for(
        &services,
        &templates(),
        ClientBuild::Cell,
        &Routing::default()
    )
    .is_empty());
}

#[test]
fn an_unrelated_service_does_not_claim_the_compile_cache_port() {
    let mut sccache = default_sccache_service();
    sccache.enabled = false;
    let mut other = BuildServiceConfig {
        enabled: true,
        ..default_sccache_service()
    };
    other.env = HashMap::from([("FOO".to_string(), "bar".to_string())]);
    let services = HashMap::from([
        ("sccache".to_string(), sccache),
        ("mycache".to_string(), other),
    ]);

    let env = client_env_for(
        &services,
        &templates(),
        ClientBuild::Cell,
        &fit_routing(&templates()),
    );
    assert_eq!(env.get("FOO").map(String::as_str), Some("bar"));
    assert!(
        !env.contains_key(BUILD_SERVICE_CLIENT_ENV),
        "only a service that supervises a compile-cache daemon may claim its \
             port against client auto-start: {env:?}"
    );
}

#[test]
fn launch_service_spawns_expected_command() {
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .withf(|cfg| {
            cfg.program == "sccache"
                && cfg.args.is_empty()
                && cfg.env.get("SCCACHE_START_SERVER").map(String::as_str) == Some("1")
                && cfg.env.get("SCCACHE_SERVER_PORT").map(String::as_str) == Some("4227")
                && cfg.confinement.is_fenced()
        })
        .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(7, vec![]))));

    let child = launch_service(
        &spawner,
        &default_sccache_service(),
        &templates(),
        &[],
        vec![],
    )
    .expect("launch should succeed");
    assert_eq!(child.id(), 7);
}

#[test]
fn a_daemon_is_granted_every_managed_roots_target_tree_by_construction() {
    let mut cfg = default_sccache_service();
    cfg.write.clear();
    let t = Templates {
        build_root: PathBuf::from("/Volumes/Builds/x"),
        ..templates()
    };
    let roots = managed_build_roots(&t);
    let expected: Vec<String> = roots
        .iter()
        .map(|root| sandbox::glob_to_regex(&target_grant_glob(root)))
        .collect();
    assert!(expected
        .iter()
        .any(|regex| regex.ends_with("/build-slots/.*/target/.*")));
    assert!(expected
        .iter()
        .any(|regex| regex.ends_with("/worktrees/.*/target/.*")));
    let config = build_service_spawn_config(&cfg, &t, &roots, vec![]).unwrap();
    let sandbox::Confinement::Fenced(policy) = &config.confinement else {
        panic!("a build service always launches fenced");
    };
    assert_eq!(policy.writable_regex, expected);
    for root in &roots {
        let grant = regex::Regex::new(&sandbox::glob_to_regex(&target_grant_glob(root))).unwrap();
        assert!(grant.is_match(
            &capability_probe_dir(root)
                .join("out_1/probe.d")
                .to_string_lossy()
        ));
        assert!(!grant.is_match(&root.join("cairn-1/src/lib.rs").to_string_lossy()));
    }
}

fn templates_in(root: &Path) -> Templates {
    Templates {
        home: root.to_path_buf(),
        cache_home: root.to_path_buf(),
        cairn_home: root.join(".cairn"),
        build_root: root.join(".cairn"),
        worktrees: root.join(".cairn").join("worktrees"),
        worktree: None,
    }
}

#[test]
fn launch_service_creates_the_pinned_daemon_temp_dir() {
    let root = tempfile::tempdir().unwrap();
    let templates = templates_in(root.path());
    let cfg = default_sccache_service();
    let dirs = daemon_temp_dirs(&cfg, &templates);
    assert!(
        !dirs.is_empty(),
        "the default sccache service must pin a daemon temp dir"
    );
    for dir in &dirs {
        assert!(!dir.exists(), "precondition: {dir:?} should not exist yet");
    }

    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(7, vec![]))));
    launch_service(&spawner, &cfg, &templates, &[], vec![]).expect("launch should succeed");

    for dir in &dirs {
        assert!(dir.is_dir(), "daemon temp dir {dir:?} was not created");
    }
}

#[test]
#[serial_test::serial(build_service_port)]
fn startup_bind_conflict_adopts_healthy_compatible_server() {
    use mockall::Sequence;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut cfg = default_sccache_service();
    cfg.ready.as_mut().unwrap().tcp = Some(addr);

    let mut sequence = Sequence::new();
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::failing(10, "bind conflict", 1))));
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::failing(11, "", 0))));

    let control = FakeListenerControl::new(Some(listener), 42, PathBuf::from("/unused/sccache"));
    let grant_dir = tempfile::tempdir().unwrap();
    let t = templates();
    write_grant_record(
        grant_dir.path(),
        &grant_record(
            42,
            root_strings(&managed_build_roots(&t)),
            &cfg,
            &t,
            "/other",
        ),
    )
    .unwrap();
    let child = reconcile_launched_service(
        &spawner,
        &control,
        &cfg,
        &t,
        &unrecorded(&grant_dir),
        vec![],
        true,
    )
    .expect("healthy server should be adopted");
    assert!(child.is_none());
    assert!(control.terminated.lock().unwrap().is_empty());
}

fn grant_record(
    pid: u32,
    roots: Vec<String>,
    cfg: &BuildServiceConfig,
    templates: &Templates,
    launcher: &str,
) -> DaemonGrantRecord {
    DaemonGrantRecord {
        pid,
        start_token: fake_token(pid),
        launch_fingerprint: cfg.launch_fingerprint(templates),
        roots,
        write_globs: Vec::new(),
        launcher_cairn_home: launcher.to_string(),
        launched_at_unix_ms: 1,
    }
}

fn unrecorded(dir: &tempfile::TempDir) -> LaunchGrant<'_> {
    LaunchGrant {
        dir: dir.path(),
        roots: &[],
        condemned: None,
    }
}

#[test]
#[serial_test::serial(build_service_port)]
fn a_healthy_server_without_a_covering_grant_is_never_adopted() {
    let temp = tempfile::tempdir().unwrap();
    let executable = temp.path().join("sccache");
    std::fs::write(&executable, "fake").unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut cfg = default_sccache_service();
    cfg.start = vec![executable.to_string_lossy().to_string()];
    cfg.ready.as_mut().unwrap().tcp = Some(addr);
    let mut spawner = MockProcessSpawner::new();
    spawner.expect_spawn().returning(|config| {
        Ok(Box::new(
            if config.env.contains_key("SCCACHE_START_SERVER") {
                MockChildProcess::failing(10, "Address already in use", 1)
            } else {
                MockChildProcess::failing(11, "", 0)
            },
        ))
    });
    let control = FakeListenerControl::new(Some(listener), 42, executable);
    let grant_dir = tempfile::tempdir().unwrap();
    match reconcile_launched_service(
        &spawner,
        &control,
        &cfg,
        &templates(),
        &unrecorded(&grant_dir),
        vec![],
        false,
    ) {
        Err(refused) => refused,
        Ok(_) => panic!("a daemon with no grant record must not be adopted"),
    };
    assert!(control.terminated.lock().unwrap().is_empty());
}

#[test]
#[serial_test::serial(build_service_port)]
fn startup_bind_conflict_terminates_verified_orphan_then_relaunches() {
    use mockall::Sequence;

    let temp = tempfile::tempdir().unwrap();
    let executable = temp.path().join("sccache");
    std::fs::write(&executable, "fake").unwrap();
    let executable = std::fs::canonicalize(executable).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut cfg = default_sccache_service();
    cfg.start = vec![executable.to_string_lossy().to_string()];
    cfg.ready.as_mut().unwrap().tcp = Some(addr);

    let mut sequence = Sequence::new();
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::failing(20, "bind conflict", 1))));
    for id in [21, 22] {
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(move |_| Ok(Box::new(MockChildProcess::failing(id, "unhealthy", 1))));
    }
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(23, vec![]))));

    let control = FakeListenerControl::new(Some(listener), 4242, executable);
    let grant_dir = tempfile::tempdir().unwrap();
    let child = reconcile_launched_service(
        &spawner,
        &control,
        &cfg,
        &templates(),
        &unrecorded(&grant_dir),
        vec![],
        true,
    )
    .expect("verified orphan should be replaced")
    .expect("replacement should be supervised");
    assert_eq!(child.id(), 23);
    assert_eq!(*control.terminated.lock().unwrap(), vec![4242]);
}

#[test]
fn listener_temp_dir_liveness_acts_only_on_confirmed_evidence() {
    let live = tempfile::tempdir().unwrap();
    let live = live.path().to_string_lossy().to_string();
    let reclaimed = tempfile::tempdir().unwrap();
    let reclaimed = reclaimed.path().to_string_lossy().to_string();
    std::fs::remove_dir_all(&reclaimed).unwrap();
    let sccache = PathBuf::from("/unused/sccache");
    let bound = || FakeListenerControl::detached(1, sccache.clone());

    let poisoned = bound().with_env("TMPDIR", &reclaimed);
    assert!(!listener_temp_dir_live(&poisoned, "127.0.0.1:1"));

    for (case, control) in [
        ("a live temp dir", bound().with_env("TMPDIR", &live)),
        ("no temp dir in the environment", bound()),
        (
            "a relative value BSD ps may have truncated",
            bound().with_env("TMPDIR", "folders"),
        ),
        (
            "an unreadable environment",
            bound().with_unreadable_environ(),
        ),
        (
            "no listener at all",
            FakeListenerControl::new(None, 1, sccache.clone()),
        ),
    ] {
        assert!(
            listener_temp_dir_live(&control, "127.0.0.1:1"),
            "{case} proves nothing and must not condemn the daemon"
        );
    }
}

#[test]
#[serial_test::serial(build_service_port)]
fn startup_bind_conflict_replaces_a_daemon_that_cannot_use_its_temp_dir() {
    use mockall::Sequence;

    let temp = tempfile::tempdir().unwrap();
    let executable = temp.path().join("sccache");
    std::fs::write(&executable, "fake").unwrap();
    let executable = std::fs::canonicalize(executable).unwrap();
    let reclaimed = tempfile::tempdir().unwrap();
    let reclaimed = reclaimed.path().to_string_lossy().to_string();
    std::fs::remove_dir_all(&reclaimed).unwrap();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut cfg = default_sccache_service();
    cfg.start = vec![executable.to_string_lossy().to_string()];
    cfg.ready.as_mut().unwrap().tcp = Some(addr);

    let mut sequence = Sequence::new();
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::failing(30, "bind conflict", 1))));
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::failing(31, "", 0))));
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(33, vec![]))));

    let control =
        FakeListenerControl::new(Some(listener), 777, executable).with_env("TMPDIR", &reclaimed);
    let grant_dir = tempfile::tempdir().unwrap();
    let child = reconcile_launched_service(
        &spawner,
        &control,
        &cfg,
        &templates(),
        &unrecorded(&grant_dir),
        vec![],
        true,
    )
    .expect("a daemon that cannot use its temp dir must be replaced")
    .expect("the replacement should be supervised");
    assert_eq!(child.id(), 33);
    assert_eq!(*control.terminated.lock().unwrap(), vec![777]);
}

#[test]
#[serial_test::serial(build_service_port)]
fn an_unvouched_verdict_never_terminates_a_listening_daemon() {
    let temp = tempfile::tempdir().unwrap();
    let executable = temp.path().join("sccache");
    std::fs::write(&executable, "fake").unwrap();
    let executable = std::fs::canonicalize(executable).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut cfg = default_sccache_service();
    cfg.start = vec![executable.to_string_lossy().to_string()];
    cfg.ready.as_mut().unwrap().tcp = Some(addr);

    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(|_| Ok(Box::new(MockChildProcess::failing(40, "unhealthy", 1))));

    let control = FakeListenerControl::new(Some(listener), 4242, executable);
    let grant_dir = tempfile::tempdir().unwrap();
    match reconcile_launched_service(
        &spawner,
        &control,
        &cfg,
        &templates(),
        &unrecorded(&grant_dir),
        vec![],
        false,
    ) {
        Err(refused) => refused,
        Ok(_) => panic!("an unvouched verdict must not authorize termination"),
    };
    assert!(
        control.terminated.lock().unwrap().is_empty(),
        "a daemon this runner cannot vouch for was killed anyway"
    );
}

#[test]
#[serial_test::serial(build_service_port)]
fn a_listener_that_dies_during_health_assessment_is_not_a_bind_conflict() {
    use mockall::Sequence;

    let root = tempfile::tempdir().unwrap();
    let executable = root.path().join("sccache");
    std::fs::write(&executable, "fake").unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let mut cfg = default_sccache_service();
    cfg.start = vec![executable.to_string_lossy().to_string()];
    cfg.ready.as_mut().unwrap().tcp = Some(addr);
    let control = FakeListenerControl::new(Some(listener), 50, executable);
    let socket = control.socket.clone();

    let mut sequence = Sequence::new();
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::failing(50, "startup failed", 1))));
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(move |_| {
            socket.lock().unwrap().take();
            Ok(Box::new(MockChildProcess::failing(51, "unhealthy", 1)))
        });
    spawner
        .expect_spawn()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(52, vec![]))));

    let child = reconcile_launched_service(
        &spawner,
        &control,
        &cfg,
        &templates_in(root.path()),
        &unrecorded(&root),
        vec![],
        false,
    )
    .expect("a port which is free at decision time must permit another launch")
    .expect("the replacement launch must be supervised");
    assert_eq!(child.id(), 52);
    assert!(control.terminated.lock().unwrap().is_empty());
}

#[test]
fn tcp_reachability_checks_every_resolved_address() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let live = listener.local_addr().unwrap();
    let closed: std::net::SocketAddr = CLOSED_ADDR.parse().unwrap();

    assert!(
        any_tcp_endpoint_reachable([closed, live]),
        "a closed first address must not hide a live address family"
    );
    assert!(
        !any_tcp_endpoint_reachable([closed]),
        "all closed addresses must report the endpoint free"
    );
}

#[test]
fn destruction_authority_is_bounded_and_reset_only_by_health() {
    let mut state = BuildServiceRuntimeDiagnostic::default();
    assert!(state.may_destroy(), "the first attempt is always allowed");
    state.consecutive_failures = 1;
    assert!(
        !state.may_destroy(),
        "an unproven probe must not keep killing a daemon it cannot vouch for"
    );

    state.round_trip_proven = true;
    assert!(state.may_destroy());
    state.consecutive_failures = DESTRUCTIVE_ATTEMPT_LIMIT;
    assert!(!state.may_destroy());

    state.consecutive_failures = 0;
    assert!(state.may_destroy());
}

#[test]
fn repeated_spawn_then_exit_reaches_backoff_and_recovery_failed() {
    let mut state = BuildServiceRuntimeDiagnostic::default();
    let mut waits = Vec::new();
    for attempt in 1..=RECOVERY_FAILED_AFTER {
        state.consecutive_failures = state.consecutive_failures.saturating_add(1);
        waits.push(restart_backoff(state.consecutive_failures, 0.0));
        state.restart_count += 1;
        state.generation += 1;
        state.enter(
            if state.consecutive_failures >= RECOVERY_FAILED_AFTER {
                "recoveryFailed"
            } else {
                "restarting"
            },
            u64::from(attempt),
        );
    }
    assert_eq!(state.consecutive_failures, RECOVERY_FAILED_AFTER);
    assert_eq!(state.lifecycle.as_deref(), Some("recoveryFailed"));
    assert!(waits.windows(2).all(|pair| pair[1] > pair[0]), "{waits:?}");
    assert!(waits.last().unwrap() >= &(RESTART_BACKOFF_MIN * 8));
    assert!(!state.may_destroy());
    assert!(recovery_exhausted(state.consecutive_failures));

    state.consecutive_failures = 0;
    state.round_trip_proven = true;
    state.enter("healthy", 99);
    assert!(state.may_destroy());
}

#[test]
fn the_machine_wide_lock_admits_one_reconciler_and_releases_on_drop() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state").join(".cairn-reconcile.lock");

    let owned = match lock_service_machine_wide(&path) {
        ReconcileOwnership::Owned(lock) => lock,
        _ => panic!("the first runner must take the lock"),
    };
    assert!(
        matches!(
            lock_service_machine_wide(&path),
            ReconcileOwnership::HeldElsewhere
        ),
        "a second runner must not reconcile the same service concurrently"
    );
    drop(owned);
    assert!(
        matches!(
            lock_service_machine_wide(&path),
            ReconcileOwnership::Owned(_)
        ),
        "the lock must be reusable once its holder is gone, or this runner \
             would stop reconciling after its first tick"
    );

    let blocked = temp.path().join("not-a-directory");
    std::fs::write(&blocked, "").unwrap();
    assert!(
        matches!(
            lock_service_machine_wide(&blocked.join("nested.lock")),
            ReconcileOwnership::Unavailable
        ),
        "an unusable lock must report itself, not masquerade as another owner"
    );

    let cfg = default_sccache_service();
    let dev = Templates {
        cairn_home: PathBuf::from("/home/u/.cairn-dev-agent-cairn-1-builder-0"),
        ..templates()
    };
    assert_eq!(
        machine_lock_path(&cfg, &templates(), "sccache"),
        machine_lock_path(&cfg, &dev, "sccache")
    );
}

#[test]
fn foreign_listener_is_never_terminated() {
    let temp = tempfile::tempdir().unwrap();
    let expected = temp.path().join("sccache");
    let foreign = temp.path().join("postgres");
    std::fs::write(&expected, "fake").unwrap();
    std::fs::write(&foreign, "fake").unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let control = FakeListenerControl::new(Some(listener), 99, foreign);
    let error = recover_listener_conflict(&control, &addr, &expected).unwrap_err();
    assert!(error.contains("refusing to terminate pid 99"));
    assert!(control.terminated.lock().unwrap().is_empty());
}

// WHY: A released ephemeral port can be rebound by any test or process before the probe; port 1
// is never ephemeral and needs root to bind, so a connect to it is always refused.
const CLOSED_ADDR: &str = "127.0.0.1:1";

#[test]
fn probe_health_tcp_liveness_healthy_when_listening_down_when_closed() {
    let spawner = MockProcessSpawner::new();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    assert_eq!(
        probe_health(
            &spawner,
            &ReadyProbe::tcp(addr),
            &HashMap::new(),
            Duration::from_secs(1),
        ),
        ServiceHealth::Healthy,
        "a listening port must probe healthy"
    );
    drop(listener);

    assert_eq!(
        probe_health(
            &spawner,
            &ReadyProbe::tcp(CLOSED_ADDR.to_string()),
            &HashMap::new(),
            Duration::from_secs(1),
        ),
        ServiceHealth::Down,
        "a closed port must probe down"
    );
}

#[test]
fn probe_health_command_probe_down_on_failure_healthy_on_success() {
    let spawner = MockProcessSpawner::new();
    let failing = ReadyProbe {
        tcp: None,
        command: Some(vec!["false".to_string()]),
        round_trip: None,
    };
    assert_eq!(
        probe_health(&spawner, &failing, &HashMap::new(), Duration::from_secs(1)),
        ServiceHealth::Down
    );
    let ok = ReadyProbe {
        tcp: None,
        command: Some(vec!["true".to_string()]),
        round_trip: None,
    };
    assert_eq!(
        probe_health(&spawner, &ok, &HashMap::new(), Duration::from_secs(1)),
        ServiceHealth::Healthy
    );
}

fn round_trip_cmd() -> Vec<String> {
    vec!["sccache".to_string(), "--show-stats".to_string()]
}

#[test]
fn round_trip_reports_the_outcome_behind_its_verdict() {
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(|_| Ok(Box::new(MockChildProcess::failing(1, "", 0))));
    let answered = run_round_trip(
        &spawner,
        &round_trip_cmd(),
        &HashMap::new(),
        Duration::from_secs(1),
    );
    assert!(answered.healthy());
    assert_eq!(
        answered.outcome,
        RoundTripOutcome::Exited {
            success: true,
            code: Some(0)
        }
    );

    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(|_| Ok(Box::new(MockChildProcess::failing(1, "boom", 1))));
    let refused = run_round_trip(
        &spawner,
        &round_trip_cmd(),
        &HashMap::new(),
        Duration::from_secs(1),
    );
    assert!(!refused.healthy());
    assert_eq!(
        refused.outcome,
        RoundTripOutcome::Exited {
            success: false,
            code: Some(1)
        }
    );
    assert!(refused.diagnostic.contains("boom"), "{refused:?}");

    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(1, vec![]))));
    let hung = run_round_trip(
        &spawner,
        &round_trip_cmd(),
        &HashMap::new(),
        Duration::from_millis(40),
    );
    assert!(!hung.healthy());
    assert_eq!(hung.outcome, RoundTripOutcome::TimedOut);
    assert!(hung.elapsed >= Duration::from_millis(40));
}

#[test]
fn round_trip_carries_the_statistics_report_it_asked_for() {
    let report: Vec<String> = SAMPLE_STATS.lines().map(str::to_string).collect();
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(move |_| Ok(Box::new(MockChildProcess::with_stdout(1, report.clone()))));
    let round_trip = run_round_trip(
        &spawner,
        &round_trip_cmd(),
        &HashMap::new(),
        Duration::from_secs(1),
    );
    let stats = parse_cache_stats(&round_trip.stdout).expect("the report must parse");
    assert_eq!(stats.compile_requests, 4_812);
    assert_eq!(stats.cache_hits, 4_101);
}

const SAMPLE_STATS: &str = "\
Compile requests                   4812
Compile requests executed           502
Cache hits                         4101
Cache misses                        502
Cache hits rate                   89.09 %
Cache timeouts                        0
Cache read errors                     1
Forced recaches                       0
Cache write errors                    2
Cache errors                          0
Compilations                        502
Compilation failures                  0
Non-cacheable compilations            0
Non-cacheable calls                 209
Cache location                  Local disk: \"/Users/u/.cache/sccache-cairn\"
Cache size                       12 GiB
Max cache size                       50 GiB
";

const FAILING_STATS: &str = "\
Compile requests                   1056
Compile requests executed           230
Cache hits                            0
Cache misses                          0
Cache timeouts                        0
Cache read errors                     0
Forced recaches                       0
Cache write errors                    0
Cache errors                          2
Compilations                          0
Compilation failures                228
Non-cacheable compilations            0
Non-cacheable calls                 823
Cache location                  Local disk: \"/Users/u/.cache/sccache-cairn\"
Cache size                      438 MiB
Max cache size                       50 GiB
";

const WARM_CACHE_BROKEN_CRATE_STATS: &str = "\
Compile requests                    900
Compile requests executed             8
Cache hits                          850
Cache misses                          0
Cache timeouts                        0
Cache read errors                     0
Forced recaches                       0
Cache write errors                    0
Cache errors                          0
Compilations                          0
Compilation failures                  8
Non-cacheable compilations            0
Non-cacheable calls                  42
Cache location                  Local disk: \"/Users/u/.cache/sccache-cairn\"
Cache size                       12 GiB
Max cache size                       50 GiB
";

fn answering_with(report: &str) -> MockChildProcess {
    let lines: Vec<String> = report.lines().map(str::to_string).collect();
    let mut child = MockChildProcess::with_stdout(1, lines);
    child.set_exited();
    child
}

fn probe_for(addr: String) -> ReadyProbe {
    ReadyProbe {
        tcp: Some(addr),
        command: None,
        round_trip: Some(round_trip_cmd()),
    }
}

fn spawner_where_the_probe(succeeds: bool, report: &'static str) -> MockProcessSpawner {
    let mut spawner = MockProcessSpawner::new();
    spawner.expect_spawn().returning(move |config| {
        if config.program == "rustc" {
            return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
        }
        if config.args.iter().any(|arg| arg == "--show-stats") {
            return Ok(Box::new(answering_with(report)));
        }
        Ok(Box::new(if succeeds {
            MockChildProcess::failing(1, "", 0)
        } else {
            MockChildProcess::failing(1, "error: Operation not permitted (os error 1)", 1)
        }))
    });
    spawner
}

fn capability_service() -> (
    BuildServiceConfig,
    Templates,
    Vec<String>,
    tempfile::TempDir,
) {
    let temp = tempfile::tempdir().unwrap();
    let templates = templates_in(temp.path());
    let roots = root_strings(&managed_build_roots(&templates));
    (default_sccache_service(), templates, roots, temp)
}

fn spawner_for_daemon_granted(granted: Vec<PathBuf>) -> MockProcessSpawner {
    let mut spawner = MockProcessSpawner::new();
    spawner.expect_spawn().returning(move |config| {
        if config.program == "rustc" {
            return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
        }
        if config.args.iter().any(|arg| arg == "--show-stats") {
            return Ok(Box::new(answering_with(FAILING_STATS)));
        }
        let out = config
            .args
            .iter()
            .skip_while(|arg| *arg != "--out-dir")
            .nth(1)
            .cloned()
            .unwrap_or_default();
        Ok(Box::new(
            if granted.iter().any(|root| Path::new(&out).starts_with(root)) {
                MockChildProcess::failing(1, "", 0)
            } else {
                MockChildProcess::failing(1, "error: Operation not permitted (os error 1)", 1)
            },
        ))
    });
    spawner
}

#[test]
fn a_daemon_granted_only_a_neutral_directory_is_unfit_for_every_managed_root() {
    let (cfg, templates, roots, _site) = capability_service();
    let spawner = spawner_for_daemon_granted(vec![canonical_path(&templates.home.join(".cache"))]);

    let report = probe_daemon_fitness(
        &spawner,
        &cfg,
        &templates,
        &HashMap::new(),
        &roots,
        Duration::from_secs(1),
    );

    assert_eq!(report.roots.len(), 2, "{report:?}");
    for root in &roots {
        match &report.roots[root] {
            RootFitness::Unfit { summary, detail } => {
                assert_eq!(summary, "write refused");
                assert!(detail.contains("Operation not permitted"), "{detail}");
                assert!(detail.contains(root.as_str()), "{detail}");
            }
            other => panic!("{root} must be unfit, not {other:?}"),
        }
        assert!(capability_probe_dir(Path::new(root)).starts_with(root));
    }
    assert_eq!(
        report.daemon_unfit, None,
        "a missing root is not a broken daemon"
    );
}

#[test]
fn a_daemon_granted_one_root_is_unfit_only_for_the_other() {
    let (cfg, templates, roots, _site) = capability_service();
    let worktrees = roots[0].clone();
    let cells = roots[1].clone();
    let spawner = spawner_for_daemon_granted(vec![PathBuf::from(&worktrees)]);

    let report = probe_daemon_fitness(
        &spawner,
        &cfg,
        &templates,
        &HashMap::new(),
        &roots,
        Duration::from_secs(1),
    );

    assert_eq!(report.roots[&worktrees], RootFitness::Proven);
    assert!(
        matches!(&report.roots[&cells], RootFitness::Unfit { summary, .. } if summary == "write refused"),
        "{report:?}"
    );
    let mut state = BuildServiceRuntimeDiagnostic {
        own_roots: roots.clone(),
        ..BuildServiceRuntimeDiagnostic::default()
    };
    state.observe_incarnation(Some((7, fake_token(7))), &roots);
    state.apply_fitness(report, 0);
    assert_eq!(state.routable_roots(), vec![worktrees]);
}

#[test]
fn a_daemon_proven_unable_to_compile_is_unfit_for_the_root() {
    let spawner = spawner_where_the_probe(false, FAILING_STATS);
    let (cfg, templates, roots, _site) = capability_service();

    let report = probe_daemon_fitness(
        &spawner,
        &cfg,
        &templates,
        &HashMap::new(),
        &roots[..1],
        Duration::from_secs(1),
    );

    match &report.roots[&roots[0]] {
        RootFitness::Unfit { detail, .. } => assert!(
            detail.contains("trivially valid"),
            "the reason must name the experiment that produced it: {detail}"
        ),
        other => panic!("expected an unfit root, not {other:?}"),
    }
}

#[test]
fn a_working_daemon_survives_a_developer_iterating_on_a_broken_crate() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let probe = probe_for(listener.local_addr().unwrap().to_string());
    let spawner = spawner_where_the_probe(true, WARM_CACHE_BROKEN_CRATE_STATS);
    let control = FakeListenerControl::new(None, 1, PathBuf::from("/unused/sccache"));
    let (cfg, templates, roots, _site) = capability_service();

    let observation = assess_service(
        &spawner,
        &control,
        &probe,
        &HashMap::new(),
        Duration::from_secs(1),
        None,
    );
    assert_eq!(observation.health, ServiceHealth::Healthy);
    let report = probe_daemon_fitness(
        &spawner,
        &cfg,
        &templates,
        &HashMap::new(),
        &roots,
        Duration::from_secs(1),
    );
    assert!(
        report
            .roots
            .values()
            .all(|fitness| *fitness == RootFitness::Proven),
        "the daemon compiled the probe, so the failures are the code's and not its own: {report:?}"
    );
    assert_eq!(report.daemon_unfit, None);
}

#[test]
fn a_daemon_still_compiling_the_probe_at_the_deadline_is_not_condemned() {
    let mut spawner = MockProcessSpawner::new();
    spawner.expect_spawn().returning(|config| {
        Ok(Box::new(if config.program == "rustc" {
            MockChildProcess::failing(1, "", 0)
        } else {
            MockChildProcess::with_stdout(1, vec![])
        }))
    });
    let (cfg, templates, roots, _site) = capability_service();
    let report = probe_daemon_fitness(
        &spawner,
        &cfg,
        &templates,
        &HashMap::new(),
        &roots[..1],
        Duration::from_millis(40),
    );
    assert!(
        matches!(report.roots[&roots[0]], RootFitness::Inconclusive(_)),
        "{report:?}"
    );
    assert_eq!(report.daemon_unfit, None);
}

#[test]
fn counters_alone_never_condemn_a_daemon() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let probe = probe_for(listener.local_addr().unwrap().to_string());
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(|_| Ok(Box::new(answering_with(FAILING_STATS))));
    let control = FakeListenerControl::new(None, 1, PathBuf::from("/unused/sccache"));

    let observation = assess_service(
        &spawner,
        &control,
        &probe,
        &HashMap::new(),
        Duration::from_secs(1),
        None,
    );

    assert_eq!(
        observation.health,
        ServiceHealth::Healthy,
        "counters alone may never condemn a daemon: they cannot tell a denied write \
             from a crate that does not compile"
    );
    assert_eq!(observation.unfit, None);
}

#[test]
fn an_unfit_daemon_costs_a_build_its_cache_hits_and_not_its_lane() {
    let unfit_daemon = Routing {
        daemon_unfit: true,
        ..fit_routing(&templates())
    };
    let unfit = client_env_for(
        &sccache_services(),
        &templates(),
        ClientBuild::Cell,
        &unfit_daemon,
    );
    assert_eq!(
        unfit.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
        Some("1")
    );
    assert_eq!(
        unfit.get("RUSTC_WRAPPER").map(String::as_str),
        Some("/home/u/.cairn/bin/cache-wrapper.sh"),
        "the wrapper must not move, or degrading would rebuild the world"
    );

    let fit = client_env_for(
        &sccache_services(),
        &templates(),
        ClientBuild::Cell,
        &fit_routing(&templates()),
    );
    assert!(!fit.contains_key(BUILD_SERVICE_UNFIT_ENV));

    let unclaimed = client_env_for(
        &sccache_services(),
        &templates(),
        ClientBuild::At(Path::new("/home/u/projects/cairn")),
        &unfit_daemon,
    );
    assert!(unclaimed.is_empty(), "{unclaimed:?}");
}

#[test]
fn cache_statistics_parse_by_exact_label_or_not_at_all() {
    let stats = parse_cache_stats(SAMPLE_STATS).expect("a real report must parse");
    assert_eq!(stats.compile_requests, 4_812);
    assert_eq!(
        stats.cache_hits, 4_101,
        "the rate line must not be read here"
    );
    assert_eq!(stats.cache_misses, 502);
    assert_eq!(stats.non_cacheable, 209);
    assert_eq!(stats.cache_errors, 3);
    assert_eq!(stats.cache_size_bytes, Some(12 * 1024 * 1024 * 1024));
    assert_eq!(stats.max_cache_size_bytes, Some(50 * 1024 * 1024 * 1024));
    assert_eq!(stats.hit_rate(), Some(4_101.0 / 4_603.0));
    assert_eq!(stats.compiles_executed, 502);
    assert_eq!(stats.compilations, 502);
    assert_eq!(stats.compile_failures, 0);

    let failing = parse_cache_stats(FAILING_STATS).expect("a real report must parse");
    assert_eq!(failing.compiles_executed, 230);
    assert_eq!(failing.compilations, 0);
    assert_eq!(failing.compile_failures, 228);

    for unusable in [
        "",
        "sccache: error: Address already in use (os error 48)",
        "Cache hits                         4101",
    ] {
        assert_eq!(
            parse_cache_stats(unusable),
            None,
            "a response with no compile-request count is not a sample: {unusable:?}"
        );
    }
}

#[test]
fn executable_identity_matches_a_bare_name_without_matching_a_stranger() {
    let expected = Path::new("/opt/homebrew/Cellar/sccache/0.15.0/bin/sccache");
    assert!(
        same_executable(Path::new("sccache"), expected),
        "a bare name is the whole of what `ps -o comm=` reports for our own daemon"
    );
    assert!(!same_executable(Path::new("postgres"), expected));
    assert!(!same_executable(Path::new("bin/sccache"), expected));
    assert!(!same_executable(Path::new(""), expected));
    assert!(!same_executable(
        Path::new("/usr/local/bin/sccache"),
        expected
    ));
}

#[test]
fn restart_backoff_grows_to_a_ceiling_and_is_spread() {
    assert_eq!(restart_backoff(1, 0.0), RESTART_BACKOFF_MIN);
    assert_eq!(restart_backoff(2, 0.0), RESTART_BACKOFF_MIN * 2);
    assert_eq!(restart_backoff(3, 0.0), RESTART_BACKOFF_MIN * 4);
    assert_eq!(restart_backoff(20, 0.0), RESTART_BACKOFF_MAX);
    assert_eq!(restart_backoff(u32::MAX, 0.0), RESTART_BACKOFF_MAX);
    assert!(restart_backoff(1, 1.0) > restart_backoff(1, 0.0));
    assert!(restart_backoff(20, 1.0) <= RESTART_BACKOFF_MAX.mul_f64(1.5));
    assert_eq!(restart_backoff(1, f64::NAN), RESTART_BACKOFF_MIN);
}

#[test]
fn byte_sizes_parse_only_when_the_unit_is_understood() {
    assert_eq!(parse_bytes("50 GiB"), Some(50 * 1024 * 1024 * 1024));
    assert_eq!(parse_bytes("349 MiB"), Some(349 * 1024 * 1024));
    assert_eq!(parse_bytes("12"), Some(12));
    assert_eq!(parse_bytes("1.5 KiB"), Some(1_536));
    assert_eq!(parse_bytes("unknown"), None);
    assert_eq!(parse_bytes("12 parsecs"), None);
}

#[test]
fn diagnostics_are_bounded_to_their_tail_on_a_character_boundary() {
    assert_eq!(bounded_tail("  boom  "), "boom");
    let long = format!("{}THE ACTUAL ERROR", "\u{e9}".repeat(DIAGNOSTIC_BYTES));
    let bounded = bounded_tail(&long);
    assert!(bounded.len() <= DIAGNOSTIC_BYTES + 4);
    assert!(bounded.ends_with("THE ACTUAL ERROR"));
    assert!(bounded.starts_with('\u{2026}'));
}

#[test]
fn probe_health_healthy_when_listening_and_round_trip_clean() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let probe = ReadyProbe {
        tcp: Some(addr),
        command: None,
        round_trip: Some(round_trip_cmd()),
    };
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(|_| Ok(Box::new(MockChildProcess::failing(1, "", 0))));
    assert_eq!(
        probe_health(&spawner, &probe, &HashMap::new(), Duration::from_secs(1)),
        ServiceHealth::Healthy
    );
}

#[test]
fn probe_health_wedged_when_listening_but_round_trip_hangs() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let probe = ReadyProbe {
        tcp: Some(addr),
        command: None,
        round_trip: Some(round_trip_cmd()),
    };
    let mut spawner = MockProcessSpawner::new();
    spawner
        .expect_spawn()
        .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(1, vec![]))));
    assert_eq!(
        probe_health(&spawner, &probe, &HashMap::new(), Duration::from_millis(40)),
        ServiceHealth::Wedged
    );
}

#[test]
fn probe_health_down_when_port_closed_skips_round_trip() {
    let probe = ReadyProbe {
        tcp: Some(CLOSED_ADDR.to_string()),
        command: None,
        round_trip: Some(round_trip_cmd()),
    };
    let spawner = MockProcessSpawner::new();
    assert_eq!(
        probe_health(&spawner, &probe, &HashMap::new(), Duration::from_secs(1)),
        ServiceHealth::Down
    );
}

#[test]
fn agent_advisory_speaks_only_for_a_currently_unhealthy_service() {
    let recovered = BuildServiceDiagnosticSnapshot {
        name: "sccache".into(),
        configured: true,
        enabled: true,
        supervised_child: false,
        config_fingerprint: Some("current".into()),
        state_dir: Some("/Users/someone/.cairn/sccache".into()),
        error_log_tail: Some("sccache: error: Address already in use (os error 48)".into()),
        runtime: BuildServiceRuntimeDiagnostic {
            last_health: Some("healthy".into()),
            failure_config: Some("current".into()),
            current_failure: None,
            ..BuildServiceRuntimeDiagnostic::default()
        },
    };
    assert_eq!(recovered.agent_advisory(), None);
    assert!(recovered.error_log_tail.is_some());

    let mut wedged = recovered.clone();
    wedged.runtime.last_health = Some("wedged".into());
    let advisory = wedged.agent_advisory().expect("a wedged daemon advises");
    assert!(advisory.contains("sccache"));
    for operator_only in [
        "supervisedChild",
        "lastHealth",
        "configured=",
        "/Users/",
        "Address already in use",
    ] {
        assert!(
            !advisory.contains(operator_only),
            "advisory must not carry {operator_only}: {advisory}"
        );
    }

    let mut failing = recovered.clone();
    failing.runtime.current_failure = Some("sccache: error: Address already in use".into());
    assert!(failing.agent_advisory().is_some());

    let mut disabled = failing.clone();
    disabled.enabled = false;
    assert_eq!(disabled.agent_advisory(), None);
}

#[test]
fn cache_hit_read_failure_is_unfit() {
    let calls = std::sync::Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let mut spawner = MockProcessSpawner::new();
    spawner.expect_spawn().returning(move |config| {
        if config.program == "rustc" {
            return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
        }
        if config.args.iter().any(|arg| arg == "--show-stats") {
            return Ok(Box::new(answering_with(SAMPLE_STATS)));
        }
        Ok(Box::new(if observed.fetch_add(1, Ordering::SeqCst) == 0 {
            MockChildProcess::failing(1, "", 0)
        } else {
            MockChildProcess::failing(1, "memory map must have a non-zero length", 1)
        }))
    });
    let (cfg, templates, roots, _site) = capability_service();
    let report = probe_daemon_fitness(
        &spawner,
        &cfg,
        &templates,
        &HashMap::new(),
        &roots[..1],
        Duration::from_secs(1),
    );
    assert_eq!(report.roots[&roots[0]], RootFitness::Proven);
    let reason = report
        .daemon_unfit
        .expect("a failed hit condemns the daemon");
    assert!(
        reason.contains("serve the cache entry it had just written"),
        "{reason}"
    );
    assert!(
        reason.contains("memory map must have a non-zero length"),
        "{reason}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn unresolved_corruption_survives_a_healthy_generic_probe() {
    let reason = "compile-cache corruption reported: corrupt archive".to_string();
    let mut state = BuildServiceRuntimeDiagnostic {
        last_health: Some("wedged".into()),
        last_probe: Some(reason.clone()),
        current_failure: Some(reason.clone()),
        stats_gap: Some(reason.clone()),
        unfit: Some(reason.clone()),
        unresolved_corruption: true,
        ..BuildServiceRuntimeDiagnostic::default()
    };

    assert!(!state.clear_unfit_after_healthy_probe(99));

    assert_eq!(state.unfit.as_deref(), Some(reason.as_str()));
    assert_eq!(state.current_failure.as_deref(), Some(reason.as_str()));
    assert_eq!(state.lifecycle.as_deref(), Some("degraded"));
}

#[test]
fn corruption_quarantine_removes_only_sharded_empty_entries() {
    let root = tempfile::tempdir().unwrap();
    let shard = root.path().join("cache").join("ab").join("cd");
    std::fs::create_dir_all(&shard).unwrap();
    let corrupt = shard.join("corrupt");
    let healthy = shard.join("healthy");
    let metadata = root.path().join(".cairn-reconcile.lock");
    std::fs::write(&corrupt, []).unwrap();
    std::fs::write(&healthy, b"archive").unwrap();
    std::fs::write(&metadata, []).unwrap();

    assert_eq!(
        quarantine_zero_length_cache_entries(root.path()),
        vec![corrupt.clone()]
    );
    assert!(!corrupt.exists());
    assert!(healthy.exists());
    assert!(metadata.exists());
}

async fn test_orchestrator(config_dir: &Path) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(config_dir.join("build-services.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

// WHY: The state directory is pinned inside config_dir because the machine-wide reconcile lock
// lives inside it; otherwise it falls back to the real home, shared with a running Cairn.
fn write_sccache_settings(config_dir: &Path, enabled: bool) {
    let state_dir = config_dir.join("sccache-state").display().to_string();
    std::fs::write(
            cairn_core::config::settings::get_settings_path(config_dir),
            format!(
                "buildServices:\n  sccache:\n    enabled: {enabled}\n    stateDir: {state_dir:?}\n    start:\n      - /opt/sccache\n"
            ),
        )
        .unwrap();
}

#[tokio::test]
async fn compile_cache_health_answers_from_the_published_observation() {
    let config_dir = tempfile::tempdir().unwrap();
    write_sccache_settings(config_dir.path(), true);
    let orch = test_orchestrator(config_dir.path()).await;

    *orch.compile_cache_service.write().unwrap() = Some(ObservedCompileCacheService {
        name: "sccache".to_string(),
        enabled: true,
        installed: false,
    });

    let health = orch
        .compile_cache_health_given(None)
        .expect("a configured compile cache must be reported");
    assert_eq!(health.service, "sccache");
    assert_eq!(health.state, CompileCacheState::NotInstalled);

    std::fs::remove_file(cairn_core::config::settings::get_settings_path(
        config_dir.path(),
    ))
    .unwrap();
    assert_eq!(
        orch.compile_cache_health_given(None)
            .map(|health| health.state),
        Some(CompileCacheState::NotInstalled)
    );
}

#[tokio::test]
async fn reconcile_publishes_what_it_observed_before_it_can_bail_out() {
    let config_dir = tempfile::tempdir().unwrap();
    write_sccache_settings(config_dir.path(), true);
    let orch = test_orchestrator(config_dir.path()).await;

    let reconciling = orch.build_service_reconcile.lock().unwrap();
    orch.ensure_build_services_ready();
    assert_eq!(
        orch.observed_compile_cache_service(),
        Some(ObservedCompileCacheService {
            name: "sccache".to_string(),
            enabled: true,
            installed: true,
        })
    );

    write_sccache_settings(config_dir.path(), false);
    orch.ensure_build_services_ready();
    drop(reconciling);
    assert_eq!(
        orch.observed_compile_cache_service()
            .map(|service| service.enabled),
        Some(false),
        "a settings edit must reach the panel through the next reconcile"
    );
    assert_eq!(
        orch.compile_cache_health().map(|health| health.state),
        Some(CompileCacheState::Disabled)
    );
}

#[tokio::test]
async fn a_read_never_establishes_the_observation_it_is_missing() {
    let config_dir = tempfile::tempdir().unwrap();
    write_sccache_settings(config_dir.path(), true);
    let orch = test_orchestrator(config_dir.path()).await;

    assert_eq!(orch.compile_cache_health(), None);
    assert_eq!(
        orch.observed_compile_cache_service(),
        None,
        "reading must leave the observation unestablished, not fill it in"
    );

    let reconciling = orch.build_service_reconcile.lock().unwrap();
    orch.ensure_build_services_ready();
    drop(reconciling);
    assert_eq!(
        orch.compile_cache_health().map(|health| health.service),
        Some("sccache".to_string())
    );
}

#[tokio::test]
async fn an_unsupported_service_sandbox_reports_disabled_with_its_reason_and_never_launches() {
    const REASON: &str = "this host cannot confine a build service";
    let config_dir = tempfile::tempdir().unwrap();
    write_sccache_settings(config_dir.path(), true);
    let mut spawner = MockProcessSpawner::new();
    spawner.expect_spawn().times(0);
    let orch = test_orchestrator_with(config_dir.path(), spawner).await;

    orch.ensure_build_services_ready_given(Some(REASON));
    orch.ensure_build_services_ready_given(Some(REASON));

    let health = orch
        .compile_cache_health_given(Some(REASON))
        .expect("a configured compile cache must be reported");
    assert_eq!(health.state, CompileCacheState::Disabled);
    assert_eq!(health.condition.as_deref(), Some(REASON));
    assert_eq!(health.consecutive_failures, 0);
    assert_eq!(health.next_attempt_unix_ms, None);
    assert_eq!(health.restart_count, 0);
}

#[test]
fn the_spawn_config_is_always_fenced_with_the_root_grants() {
    let t = templates();
    let roots = managed_build_roots(&t);
    let config =
        build_service_spawn_config(&default_sccache_service(), &t, &roots, vec![]).unwrap();
    let sandbox::Confinement::Fenced(policy) = &config.confinement else {
        panic!("a build service always launches fenced");
    };
    assert!(!policy.writable_regex.is_empty());
    #[cfg(target_os = "linux")]
    {
        let mut command = std::process::Command::new("/bin/true");
        let refused = sandbox::install_pre_exec(&mut command, policy)
            .expect_err("Linux refuses the daemon's real policy");
        assert_eq!(refused.kind(), std::io::ErrorKind::Unsupported);
    }
}

#[cfg(target_os = "macos")]
#[test]
fn service_sandbox_unsupported_matches_the_platform() {
    assert_eq!(service_sandbox_unsupported(), None);
}

#[test]
fn a_record_for_another_pid_or_start_token_is_not_this_daemons_grant() {
    let dir = tempfile::tempdir().unwrap();
    let t = templates();
    let cfg = default_sccache_service();
    let own = root_strings(&managed_build_roots(&t));
    let control = FakeListenerControl::detached(42, PathBuf::from("/unused/sccache"));

    write_grant_record(
        dir.path(),
        &grant_record(41, own.clone(), &cfg, &t, "/other"),
    )
    .unwrap();
    match running_grant_verdict(&control, "127.0.0.1:1", &cfg, &t, dir.path()) {
        GrantVerdict::Stale(stale) => {
            assert!(
                stale.reason.contains("not the listening pid 42"),
                "{stale:?}"
            );
            assert_eq!(
                stale.record, None,
                "a record about another process covers nothing"
            );
        }
        covered => panic!("{covered:?}"),
    }

    let mut reused = grant_record(42, own.clone(), &cfg, &t, "/other");
    reused.start_token = "start-earlier".into();
    write_grant_record(dir.path(), &reused).unwrap();
    assert!(matches!(
        running_grant_verdict(&control, "127.0.0.1:1", &cfg, &t, dir.path()),
        GrantVerdict::Stale(GrantStale { record: None, .. })
    ));

    write_grant_record(dir.path(), &grant_record(42, own, &cfg, &t, "/other")).unwrap();
    assert!(matches!(
        running_grant_verdict(&control, "127.0.0.1:1", &cfg, &t, dir.path()),
        GrantVerdict::Covered(_)
    ));
}

#[test]
fn runners_sharing_a_daemon_converge_on_the_union_of_their_roots() {
    let dir = tempfile::tempdir().unwrap();
    let installed = templates();
    let dev = Templates {
        cairn_home: PathBuf::from("/home/u/.cairn-dev-x"),
        build_root: PathBuf::from("/Volumes/Builds/dev-x"),
        ..templates()
    };
    let installed_roots = root_strings(&managed_build_roots(&installed));
    let dev_roots = root_strings(&managed_build_roots(&dev));
    register_runner_roots(dir.path(), &dev, &dev_roots).unwrap();
    let mut gone = std::process::Command::new("true").spawn().unwrap();
    let gone_pid = gone.id();
    gone.wait().unwrap();
    let stale_path = registration_path(dir.path(), Path::new("/home/u/.cairn-gone"));
    write_json_atomically(
        &stale_path,
        &RootRegistration {
            cairn_home: "/home/u/.cairn-gone".into(),
            roots: vec!["/gone/build-slots".into()],
            runner_pid: gone_pid,
            runner_start_token: Some("long-gone".into()),
            updated_at_unix_ms: 1,
        },
    )
    .unwrap();

    let union = live_registered_roots(dir.path(), &installed_roots);
    assert_eq!(&union[..installed_roots.len()], &installed_roots[..]);
    for root in &dev_roots {
        assert!(
            union.contains(root),
            "{union:?} lacks the live runner's {root}"
        );
    }
    assert!(!union.contains(&"/gone/build-slots".to_string()));
    assert!(
        !stale_path.exists(),
        "a gone runner's registration is pruned"
    );

    let mut dev_cfg = default_sccache_service();
    dev_cfg.write.push("/dev/only/**".into());
    let control = FakeListenerControl::detached(42, PathBuf::from("/unused/sccache"));
    write_grant_record(
        dir.path(),
        &grant_record(42, union, &dev_cfg, &dev, "/home/u/.cairn-dev-x"),
    )
    .unwrap();
    assert!(matches!(
        running_grant_verdict(
            &control,
            "127.0.0.1:1",
            &default_sccache_service(),
            &installed,
            dir.path()
        ),
        GrantVerdict::Covered(_)
    ));
    assert!(matches!(
        running_grant_verdict(&control, "127.0.0.1:1", &dev_cfg, &dev, dir.path()),
        GrantVerdict::Covered(_)
    ));
}

#[test]
fn a_fresh_incarnation_routes_nothing_until_each_root_is_proven() {
    let roots = vec!["/r/worktrees".to_string(), "/r/build-slots".to_string()];
    let mut state = BuildServiceRuntimeDiagnostic {
        own_roots: roots.clone(),
        ..BuildServiceRuntimeDiagnostic::default()
    };
    state.observe_incarnation(Some((1, fake_token(1))), &roots);
    state.proven_roots = roots.clone();
    assert_eq!(state.routable_roots(), roots);

    state.observe_incarnation(Some((2, fake_token(2))), &roots);
    assert!(state.routable_roots().is_empty());
    assert_eq!(state.routing().roots, Vec::<String>::new());
    assert_eq!(state.roots_awaiting_probe(0), roots);

    state.apply_fitness(
        FitnessReport {
            roots: BTreeMap::from([(roots[0].clone(), RootFitness::Proven)]),
            daemon_unfit: None,
        },
        0,
    );
    assert_eq!(state.routable_roots(), vec![roots[0].clone()]);

    let inconclusive = || FitnessReport {
        roots: BTreeMap::from([(roots[1].clone(), RootFitness::Inconclusive("queued".into()))]),
        daemon_unfit: None,
    };
    state.apply_fitness(inconclusive(), 1_000);
    assert!(state.roots_awaiting_probe(1_000).is_empty());
    assert_eq!(state.roots_awaiting_probe(61_000), vec![roots[1].clone()]);
    state.apply_fitness(inconclusive(), 61_000);
    assert!(state.roots_awaiting_probe(61_000 + 119_999).is_empty());
    assert_eq!(
        state.roots_awaiting_probe(61_000 + 120_000),
        vec![roots[1].clone()]
    );
    assert_eq!(probe_retry_after(40), PROBE_RETRY_MAX);
}

struct DaemonHarness {
    _machine: tempfile::TempDir,
    config_dir: PathBuf,
    templates: Templates,
    cfg: BuildServiceConfig,
    control: Arc<FakeListenerControl>,
    launches: Arc<AtomicUsize>,
    probe_compiles: Arc<AtomicUsize>,
    orch: Orchestrator,
}

const LISTENING_PID: u32 = 4242;

async fn daemon_harness(build_root: impl FnOnce(&Path) -> PathBuf) -> DaemonHarness {
    let machine = tempfile::tempdir().unwrap();
    let home = machine.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let mut templates = templates_in(&home);
    templates.build_root = build_root(machine.path());
    let executable = home.join("sccache");
    std::fs::write(&executable, "fake").unwrap();
    let executable = std::fs::canonicalize(executable).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut cfg = default_sccache_service();
    cfg.start = vec![executable.display().to_string()];
    cfg.ready.as_mut().unwrap().tcp = Some(addr.clone());
    cfg.state_dir = Some("{home}/state".into());
    let control = Arc::new(FakeListenerControl::new(
        Some(listener),
        LISTENING_PID,
        executable,
    ));
    let launches = Arc::new(AtomicUsize::new(0));
    let probe_compiles = Arc::new(AtomicUsize::new(0));
    let mut spawner = MockProcessSpawner::new();
    {
        let control = control.clone();
        let launches = launches.clone();
        let probe_compiles = probe_compiles.clone();
        spawner.expect_spawn().returning(move |config| {
            if config.program == "rustc" {
                return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
            }
            if config.args.iter().any(|arg| arg == "--show-stats") {
                return Ok(Box::new(answering_with(SAMPLE_STATS)));
            }
            if config.args.first().is_some_and(|arg| arg == "rustc") {
                probe_compiles.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
            }
            assert!(
                config.env.contains_key("SCCACHE_START_SERVER"),
                "unexpected spawn: {} {:?}",
                config.program,
                config.args
            );
            let launch = launches.fetch_add(1, Ordering::SeqCst) as u32 + 1;
            if control.is_listening() {
                return Ok(Box::new(MockChildProcess::failing(
                    1_000 + launch,
                    "Address already in use",
                    1,
                )));
            }
            control.relisten(&addr, 2_000 + launch);
            Ok(Box::new(MockChildProcess::with_stdout(
                2_000 + launch,
                vec![],
            )))
        });
    }
    let config_dir = machine.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    cairn_core::config::settings::upsert_build_service(&config_dir, "sccache", &cfg).unwrap();
    let orch = test_orchestrator_with(&config_dir, spawner).await;
    DaemonHarness {
        _machine: machine,
        config_dir,
        templates,
        cfg,
        control,
        launches,
        probe_compiles,
        orch,
    }
}

impl DaemonHarness {
    fn grant_dir(&self) -> PathBuf {
        grant_state_dir(&self.cfg, &self.templates, "sccache")
    }

    fn own_roots(&self) -> Vec<String> {
        root_strings(&managed_build_roots(&self.templates))
    }

    fn record(&self, pid: u32, roots: Vec<String>, launcher: &str) {
        write_grant_record(
            &self.grant_dir(),
            &grant_record(pid, roots, &self.cfg, &self.templates, launcher),
        )
        .unwrap();
    }

    fn own_launcher(&self) -> String {
        self.templates.cairn_home.display().to_string()
    }

    fn reconcile(&self, cfg: &BuildServiceConfig) {
        self.orch.reconcile_registered_service(
            &*self.control,
            "sccache",
            cfg,
            &self.templates,
            &self.own_roots(),
            vec![],
            true,
        );
    }

    fn runtime(&self) -> BuildServiceRuntimeDiagnostic {
        self.orch
            .build_service_runtime
            .lock()
            .unwrap()
            .get("sccache")
            .cloned()
            .unwrap_or_default()
    }

    fn cell_env(&self) -> HashMap<String, String> {
        client_env_for(
            &HashMap::from([("sccache".to_string(), self.cfg.clone())]),
            &self.templates,
            ClientBuild::Cell,
            &self.runtime().routing(),
        )
    }
}

async fn test_orchestrator_with(config_dir: &Path, spawner: MockProcessSpawner) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(config_dir.join("build-services.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().with_process(spawner).build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

async fn harness_with_a_moved_build_root() -> DaemonHarness {
    let harness = daemon_harness(|machine| machine.join("volume")).await;
    let old_roots = root_strings(&managed_build_roots(&Templates {
        build_root: harness.templates.cairn_home.clone(),
        ..harness.templates.clone()
    }));
    harness.record(LISTENING_PID, old_roots, "/home/u/.cairn-other");
    harness
}

#[tokio::test]
#[serial_test::serial(build_service_port)]
async fn a_daemon_recorded_with_an_old_build_root_is_relaunched_without_refusing_a_lane() {
    let harness = harness_with_a_moved_build_root().await;
    let cell_root = cell_build_root(&harness.templates).display().to_string();

    harness.reconcile(&harness.cfg);

    let runtime = harness.runtime();
    assert_eq!(runtime.current_failure, None);
    assert_eq!(runtime.failure_config, None);
    assert_eq!(harness.launches.load(Ordering::SeqCst), 2);
    assert_eq!(
        *harness.control.terminated.lock().unwrap(),
        vec![LISTENING_PID]
    );
    let record = read_grant_record(&harness.grant_dir()).expect("the relaunch records its grant");
    assert_eq!(record.pid, 2_002);
    assert_eq!(record.start_token, fake_token(2_002));
    assert!(record.roots.contains(&cell_root), "{record:?}");
    assert!(
        record
            .write_globs
            .contains(&target_grant_glob(Path::new(&cell_root))),
        "{record:?}"
    );
    assert_eq!(runtime.incarnation, Some((2_002, fake_token(2_002))));
    assert_eq!(
        harness
            .cell_env()
            .get(BUILD_SERVICE_UNFIT_ENV)
            .map(String::as_str),
        Some("1")
    );

    harness.reconcile(&harness.cfg);
    let runtime = harness.runtime();
    assert_eq!(runtime.lifecycle.as_deref(), Some("healthy"));
    assert_eq!(runtime.grant_stale, None);
    assert_eq!(runtime.consecutive_failures, 0);
}

async fn stale_grant_reconciled_without_destroy() -> (BuildServiceDiagnosticSnapshot, DaemonHarness)
{
    let harness = harness_with_a_moved_build_root().await;
    let exhausted = "the service remained down after 5 consecutive launch attempts";
    write_recovery_failure(
        &harness.cfg,
        &harness.templates,
        RECOVERY_FAILED_AFTER,
        exhausted,
    )
    .unwrap();
    {
        let mut diagnostics = harness.orch.build_service_runtime.lock().unwrap();
        let state = diagnostics.entry("sccache".to_string()).or_default();
        state.round_trip_proven = true;
        state.consecutive_failures = RECOVERY_FAILED_AFTER;
        state.current_failure = Some(exhausted.to_string());
        state.failure_config = Some(service_config_fingerprint(&harness.cfg));
        state.enter("recoveryFailed", 1);
    }
    assert!(
        harness
            .orch
            .build_service_diagnostic_snapshot("sccache")
            .current_failure()
            .is_some(),
        "precondition: the exhausted recovery refuses lanes"
    );
    harness.reconcile(&harness.cfg);
    assert!(
        read_recovery_failure(&harness.cfg, &harness.templates).is_none(),
        "the persisted failure no longer describes an answering daemon"
    );
    let snapshot = harness.orch.build_service_diagnostic_snapshot("sccache");
    (snapshot, harness)
}

#[tokio::test]
#[serial_test::serial(build_service_port)]
async fn a_daemon_recorded_with_an_old_build_root_is_not_adopted_and_never_refuses_a_lane() {
    let (snapshot, harness) = stale_grant_reconciled_without_destroy().await;
    let cell_root = cell_build_root(&harness.templates).display().to_string();

    assert_eq!(harness.launches.load(Ordering::SeqCst), 0);
    assert!(harness.control.terminated.lock().unwrap().is_empty());
    let runtime = harness.runtime();
    assert_eq!(runtime.current_failure, None);
    assert_eq!(runtime.failure_config, None);
    assert_eq!(snapshot.current_failure(), None);
    assert_eq!(runtime.lifecycle.as_deref(), Some("degraded"));
    assert_eq!(runtime.last_health.as_deref(), Some("healthy"));
    let note = runtime
        .grant_stale
        .clone()
        .expect("the stale grant is named");
    assert!(!note.relaunching);

    let env = harness.cell_env();
    assert_eq!(
        env.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
        Some("1")
    );
    let routed = env
        .get(BUILD_SERVICE_ROOTS_ENV)
        .cloned()
        .unwrap_or_default();
    assert!(!routed.split(':').any(|root| root == cell_root), "{routed}");
}

#[test]
fn the_runner_installs_a_gated_wrapper_and_keeps_a_newer_one() {
    assert!(BUNDLED_CACHE_WRAPPER.contains(WRAPPER_OUT_DIR_GATE));
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("bin").join("cache-wrapper.sh");
    assert!(install_cache_wrapper(&path).unwrap());
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        BUNDLED_CACHE_WRAPPER
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o755
        );
    }
    std::fs::write(&path, "#!/usr/bin/env bash\nexec \"$@\"\n").unwrap();
    assert!(install_cache_wrapper(&path).unwrap());
    assert!(wrapper_has_gate(&path));
    let newer = format!("#!/usr/bin/env bash\n# {WRAPPER_OUT_DIR_GATE}\n# newer\n");
    std::fs::write(&path, &newer).unwrap();
    assert!(!install_cache_wrapper(&path).unwrap());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), newer);
}

#[test]
fn routing_is_withheld_while_the_wrapper_lacks_the_gate() {
    let temp = tempfile::tempdir().unwrap();
    let wrapper = temp.path().join("cache-wrapper.sh");
    std::fs::write(&wrapper, "#!/usr/bin/env bash\nexec sccache \"$@\"\n").unwrap();
    let mut cfg = default_sccache_service();
    for key in WRAPPER_ENV_KEYS {
        cfg.env.insert(key.into(), wrapper.display().to_string());
    }
    let services = HashMap::from([("sccache".to_string(), cfg)]);
    let t = templates();
    let env_for = |routing: Routing| {
        let routing = routing_the_wrapper_can_enforce(routing, &merge_client_env(&services, &t));
        client_env_for(&services, &t, ClientBuild::Cell, &routing)
    };

    let old = env_for(fit_routing(&t));
    assert_eq!(
        old.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
        Some("1")
    );
    assert_eq!(
        old.get(BUILD_SERVICE_ROOTS_ENV).map(String::as_str),
        Some("")
    );

    std::fs::write(&wrapper, BUNDLED_CACHE_WRAPPER).unwrap();
    let gated = env_for(fit_routing(&t));
    assert!(!gated.contains_key(BUILD_SERVICE_UNFIT_ENV), "{gated:?}");

    std::fs::remove_file(&wrapper).unwrap();
    assert_eq!(
        env_for(fit_routing(&t))
            .get(BUILD_SERVICE_UNFIT_ENV)
            .map(String::as_str),
        Some("1")
    );
}

#[tokio::test]
#[serial_test::serial(build_service_port)]
async fn the_capability_probe_runs_once_per_incarnation() {
    let harness = daemon_harness(|machine| machine.join("volume")).await;
    for root in harness.own_roots() {
        std::fs::create_dir_all(root).unwrap();
    }
    harness.record(LISTENING_PID, harness.own_roots(), &harness.own_launcher());

    for _ in 0..3 {
        harness.reconcile(&harness.cfg);
    }
    assert_eq!(harness.probe_compiles.load(Ordering::SeqCst), 3);
    let runtime = harness.runtime();
    assert_eq!(runtime.lifecycle.as_deref(), Some("healthy"));
    assert_eq!(runtime.routing().roots, harness.own_roots());
    assert!(runtime.fitness().is_empty(), "{:?}", runtime.fitness());
    assert!(!harness.cell_env().contains_key(BUILD_SERVICE_UNFIT_ENV));
    assert_eq!(harness.launches.load(Ordering::SeqCst), 0);

    harness.control.set_pid(5_000);
    harness.record(5_000, harness.own_roots(), &harness.own_launcher());
    harness.reconcile(&harness.cfg);
    assert_eq!(harness.probe_compiles.load(Ordering::SeqCst), 6);
    harness.reconcile(&harness.cfg);
    assert_eq!(harness.probe_compiles.load(Ordering::SeqCst), 6);
}

#[tokio::test]
async fn build_draft_refuses_stale_state_and_republishes_without_stopping_the_child() {
    use cairn_core::internal::operator_requests::settings_change::document_snapshot;
    use cairn_uri::SettingsSection;
    use orchestrator::owned_workspace_settings::apply_build;

    let config_dir = tempfile::tempdir().unwrap();
    write_sccache_settings(config_dir.path(), true);
    let mut config = cairn_core::config::settings::load_build_services(config_dir.path())
        .remove("sccache")
        .unwrap();
    config
        .env
        .insert("AWS_SECRET_ACCESS_KEY".into(), "saved-aws-sentinel".into());
    config.launch_env.insert(
        "SCCACHE_WEBDAV_TOKEN".into(),
        "saved-webdav-sentinel".into(),
    );
    config
        .start
        .extend(["--token".into(), "saved-argv-sentinel".into()]);
    config.ready = Some(cairn_config::build_services::ReadyProbe {
        command: Some(vec![
            "cache".into(),
            "redis://:saved-probe-sentinel@host".into(),
        ]),
        round_trip: Some(vec!["cache".into(), "saved-positional-sentinel".into()]),
        ..Default::default()
    });
    cairn_core::config::settings::upsert_build_service(config_dir.path(), "sccache", &config)
        .unwrap();
    let orch = Arc::new(test_orchestrator(config_dir.path()).await);
    orch.build_service_children.lock().unwrap().insert(
        "sccache".into(),
        Box::new(MockChildProcess::with_stdout(7, vec![])),
    );

    let snapshot = || document_snapshot(&orch, SettingsSection::BuildServices);
    let (before, baseline) = snapshot().unwrap();
    assert_eq!(
        before["sccache"]["env"],
        serde_json::json!({"AWS_SECRET_ACCESS_KEY": null})
    );
    assert_eq!(
        before["sccache"]["launchEnv"],
        serde_json::json!({"SCCACHE_WEBDAV_TOKEN": null})
    );
    assert!(!before.to_string().contains("sentinel"));

    config.env.insert(
        "AWS_SECRET_ACCESS_KEY".into(),
        "rotated-aws-sentinel".into(),
    );
    cairn_core::config::settings::upsert_build_service(config_dir.path(), "sccache", &config)
        .unwrap();
    let (after, rotated) = snapshot().unwrap();
    assert_eq!(before, after);
    assert_ne!(baseline, rotated);
    let disable = serde_json::json!({"op":"enable","name":"sccache","enabled":false});
    assert!(apply_build(&orch, &disable, &baseline).await.is_err());
    apply_build(&orch, &disable, &rotated).await.unwrap();
    config.enabled = false;
    assert_eq!(
        cairn_core::config::settings::load_build_services(config_dir.path())["sccache"],
        config
    );
    assert_eq!(
        orch.observed_compile_cache_service()
            .map(|service| service.enabled),
        Some(false)
    );

    let delete = serde_json::json!({"op":"delete","name":"sccache"});
    assert!(apply_build(&orch, &delete, &baseline).await.is_err());
    let (_, current) = snapshot().unwrap();
    apply_build(&orch, &delete, &current).await.unwrap();
    assert!(orch.observed_compile_cache_service().is_none());
    assert!(orch
        .build_service_children
        .lock()
        .unwrap()
        .contains_key("sccache"));
}

async fn reconcile_after_settings_change(
    change: impl FnOnce(&mut BuildServiceConfig),
) -> (bool, Option<String>) {
    let harness = daemon_harness(|machine| machine.join("volume")).await;
    harness.record(LISTENING_PID, harness.own_roots(), &harness.own_launcher());
    let mut changed = harness.cfg.clone();
    change(&mut changed);
    cairn_core::config::settings::upsert_build_service(&harness.config_dir, "sccache", &changed)
        .unwrap();
    let reloaded = cairn_core::config::settings::load_build_services(&harness.config_dir)
        .remove("sccache")
        .expect("the upserted service");
    assert_eq!(reloaded, changed);
    harness.reconcile(&reloaded);
    let relaunched = harness.launches.load(Ordering::SeqCst) > 0;
    if relaunched {
        let record = read_grant_record(&harness.grant_dir()).unwrap();
        assert_eq!(
            record.launch_fingerprint,
            reloaded.launch_fingerprint(&harness.templates)
        );
        assert_eq!(harness.runtime().current_failure, None);
    }
    (relaunched, harness.runtime().last_restart_reason)
}

#[tokio::test]
#[serial_test::serial(build_service_port)]
async fn a_settings_upsert_that_changes_write_relaunches_the_service() {
    let (relaunched, reason) =
        reconcile_after_settings_change(|cfg| cfg.write.push("/opt/extra/**".into())).await;
    assert!(relaunched);
    assert_eq!(
        reason.as_deref(),
        Some("launch fingerprint changed (write)")
    );

    let (relaunched, reason) =
        reconcile_after_settings_change(|cfg| cfg.start.push("--foreground".into())).await;
    assert!(relaunched);
    assert_eq!(
        reason.as_deref(),
        Some("launch fingerprint changed (start)")
    );

    let (relaunched, reason) = reconcile_after_settings_change(|cfg| {
        cfg.launch_env.insert("SCCACHE_LOG".into(), "debug".into());
    })
    .await;
    assert!(relaunched);
    assert_eq!(
        reason.as_deref(),
        Some("launch fingerprint changed (launchEnv)")
    );

    let (relaunched, reason) = reconcile_after_settings_change(|cfg| {
        cfg.env.insert("SCCACHE_CACHE_SIZE".into(), "60G".into());
    })
    .await;
    assert!(!relaunched);
    assert_eq!(reason, None);
}

#[tokio::test]
#[serial_test::serial(build_service_port)]
async fn a_stale_grant_never_refuses_check_dispatch() {
    let (snapshot, _harness) = stale_grant_reconciled_without_destroy().await;
    assert!(
        snapshot.runtime.grant_stale.is_some(),
        "the fixture must be the stale-grant state: {snapshot:?}"
    );
    assert_eq!(active_build_service_failure(&snapshot), None);
}
