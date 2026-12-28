use cairn_common::identity::PrincipalRef;
use cairn_config::project_source::ProjectConfigSource;
use cairn_core::config::project_settings::{prepare_project_settings, ProjectSettingsFile};
use cairn_core::config::project_source::live_config_path;
use cairn_core::config::project_source_context::ProjectSourceContext;
use cairn_core::internal::orchestrator::{JjStoreGuard, StoreLockClass};
pub use cairn_core::projects::default_branch::testing::*;
use cairn_core::projects::default_branch::*;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
fn declare(branch: &str) -> Option<DefaultBranchChange<'_>> {
    Some(DefaultBranchChange {
        branch,
        config: ConfigDefault::Declare,
    })
}
async fn change_default(
    fixture: &Fixture,
    change: Option<DefaultBranchChange<'_>>,
    held: Option<&JjStoreGuard>,
    timeout: Duration,
) -> Result<(), String> {
    write_project_settings_within(
        &fixture.orch,
        &fixture.orch.db.local,
        "p",
        &fixture.repo,
        change,
        held,
        Some(&PrincipalRef::Machine {
            device_id: "test".into(),
        }),
        timeout,
        |config| {
            config.setup_commands = Some(vec!["echo changed".to_string()]);
            Ok(())
        },
    )
    .await
}
#[tokio::test]
async fn busy_store_refuses_a_default_change_before_any_write() {
    let fixture = unversioned_fixture().await;
    let _preparation = fixture
        .orch
        .hold_jj_store_lock_on_another_task(
            &fixture.store(),
            StoreLockClass::Foreground,
            "test base preparation",
        )
        .await;

    change_default(
        &fixture,
        declare("develop"),
        None,
        Duration::from_millis(50),
    )
    .await
    .unwrap_err();

    assert_eq!(fixture.stored_default().await.as_deref(), Some("main"));
    assert!(!live_config_path(&fixture.repo).exists());
}
#[tokio::test]
async fn default_change_waits_for_a_base_preparation_holding_the_guard() {
    let fixture = Arc::new(unversioned_fixture().await);
    let preparation_guard = fixture
        .orch
        .acquire_jj_store_lock(
            &fixture.store(),
            StoreLockClass::Foreground,
            "test base preparation",
        )
        .await;
    let validated = fixture.stored_default().await;

    let writer = {
        let fixture = fixture.clone();
        cairn_common::task::spawn(async move {
            change_default(&fixture, declare("develop"), None, Duration::from_secs(30)).await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!writer.is_finished(), "the writer must wait for the guard");
    let installed = fixture.stored_default().await;
    assert_eq!(validated, installed);
    assert_eq!(installed.as_deref(), Some("main"));
    assert_eq!(fixture.declared_default(), None);
    drop(preparation_guard);

    tokio::time::timeout(Duration::from_secs(10), writer)
        .await
        .expect("the writer proceeds once the guard is released")
        .unwrap()
        .unwrap();
    assert_eq!(fixture.stored_default().await.as_deref(), Some("develop"));
    assert_eq!(fixture.declared_default().as_deref(), Some("develop"));
}
#[tokio::test]
async fn held_guard_is_lent_rather_than_reacquired() {
    let fixture = Arc::new(unversioned_fixture().await);
    let task = {
        let fixture = fixture.clone();
        cairn_common::task::spawn(async move {
            let guard = fixture
                .orch
                .acquire_jj_store_lock(
                    &fixture.store(),
                    StoreLockClass::Foreground,
                    "test logical write transaction",
                )
                .await;
            change_default(
                &fixture,
                declare("develop"),
                Some(&guard),
                Duration::from_millis(50),
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("a lent guard never waits on itself")
        .unwrap()
        .unwrap();
    assert_eq!(fixture.stored_default().await.as_deref(), Some("develop"));
}
#[tokio::test]
async fn versioned_default_change_preserves_declaration_and_row() {
    let fixture = fixture().await;
    let config = live_config_path(&fixture.repo);
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    let original = "defaultBranch: main\nsetupCommands:\n  - echo original\n";
    std::fs::write(&config, original).unwrap();
    git(&["add", ".cairn/config.yaml"], &fixture.repo);
    git(&["commit", "-qm", "declare default"], &fixture.repo);
    let before = cairn_core_base::jj::tests::git_stdout(&fixture.repo, &["rev-parse", "HEAD"]);
    let error = change_default(&fixture, declare("develop"), None, Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(error.contains("reviewed branch"), "{error}");
    assert_eq!(fixture.stored_default().await.as_deref(), Some("main"));
    assert_eq!(std::fs::read_to_string(config).unwrap(), original);
    assert_eq!(
        cairn_core_base::jj::tests::git_stdout(&fixture.repo, &["rev-parse", "HEAD"]),
        before
    );
}
#[tokio::test]
async fn versioned_noop_config_allows_database_default_transition() {
    let fixture = fixture().await;
    let config = live_config_path(&fixture.repo);
    for declaration in [None, Some("release")] {
        if let Some(branch) = declaration {
            std::fs::create_dir_all(config.parent().unwrap()).unwrap();
            std::fs::write(&config, format!("defaultBranch: {branch}\n")).unwrap();
        }
        let before = std::fs::read(&config).ok();
        let branch = declaration.unwrap_or("develop");
        write_project_settings_within(
            &fixture.orch,
            &fixture.orch.db.local,
            "p",
            &fixture.repo,
            Some(DefaultBranchChange {
                branch,
                config: ConfigDefault::FollowIfDeclared,
            }),
            None,
            Some(&PrincipalRef::Machine {
                device_id: "test".into(),
            }),
            Duration::from_secs(5),
            |_| Ok(()),
        )
        .await
        .unwrap();
        assert_eq!(fixture.stored_default().await.as_deref(), Some(branch));
        assert_eq!(std::fs::read(&config).ok(), before);
    }
}
#[tokio::test]
async fn guard_on_another_store_does_not_cover_the_project() {
    let fixture = unversioned_fixture().await;
    let other = fixture
        .orch
        .acquire_jj_store_lock(
            Path::new("/fixture/other-store"),
            StoreLockClass::Foreground,
            "test other store",
        )
        .await;
    let _preparation = fixture
        .orch
        .hold_jj_store_lock_on_another_task(
            &fixture.store(),
            StoreLockClass::Foreground,
            "test base preparation",
        )
        .await;

    change_default(
        &fixture,
        declare("develop"),
        Some(&other),
        Duration::from_millis(50),
    )
    .await
    .unwrap_err();
    assert_eq!(fixture.stored_default().await.as_deref(), Some("main"));
}
#[tokio::test]
async fn follow_if_declared_rewrites_only_an_existing_declaration() {
    let fixture = unversioned_fixture().await;
    let follow = |branch| {
        Some(DefaultBranchChange {
            branch,
            config: ConfigDefault::FollowIfDeclared,
        })
    };

    change_default(&fixture, follow("develop"), None, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(fixture.stored_default().await.as_deref(), Some("develop"));
    assert_eq!(fixture.declared_default(), None);

    change_default(&fixture, declare("staging"), None, Duration::from_secs(5))
        .await
        .unwrap();
    change_default(&fixture, follow("release"), None, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(fixture.stored_default().await.as_deref(), Some("release"));
    assert_eq!(fixture.declared_default().as_deref(), Some("release"));
}
#[tokio::test]
#[serial_test::serial(jj)]
async fn declared_checks_reads_default_tip_without_committing_local_edits() {
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        return;
    };
    let fixture = fixture().await;
    let config = live_config_path(&fixture.repo);
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    std::fs::write(&config, "checks:\n  unit:\n    command: echo committed\n").unwrap();
    git(&["add", ".cairn/config.yaml"], &fixture.repo);
    git(&["commit", "-qm", "declare checks"], &fixture.repo);
    let jj = cairn_core_base::jj::environment_with_binary(bin, &fixture.orch.config_dir);
    cairn_core_base::jj::ensure_project_store(&jj, &fixture.store(), &fixture.repo).unwrap();
    let before =
        cairn_core_base::jj::tests::git_stdout(&fixture.repo, &["rev-list", "--all", "--reflog"]);
    let tip = cairn_core_base::jj::tests::git_stdout(&fixture.repo, &["rev-parse", "main"]);
    let local = "checks:\n  local-only:\n    command: echo uncommitted\n";
    std::fs::write(&config, local).unwrap();

    let declared = cairn_core::projects::declared_checks(&fixture.orch, "p")
        .await
        .unwrap();
    assert_eq!(declared.branch, "main");
    assert_eq!(declared.commit, tip.trim());
    assert_eq!(declared.checks.len(), 1);
    assert_eq!(declared.checks["unit"].command, "echo committed");
    assert!(!declared.checks.contains_key("local-only"));
    assert_eq!(std::fs::read_to_string(&config).unwrap(), local);
    assert_eq!(
        cairn_core_base::jj::tests::git_stdout(&fixture.repo, &["rev-list", "--all", "--reflog"]),
        before,
        "observing the committed declarations must create no commit"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn declared_checks_with_an_origin_never_read_the_checkout() {
    use cairn_core::projects::{declared_checks, declared_checks_at_branch};
    use cairn_core_base::jj;

    let Some(bin) = jj::tests::jj_bin() else {
        return;
    };
    let fixture = fixture().await;
    let repo = &fixture.repo;
    let config = live_config_path(repo);
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    let commit = |yaml: &str| {
        std::fs::write(&config, yaml).unwrap();
        git(&["add", ".cairn/config.yaml"], repo);
        git(&["commit", "-qm", "checks"], repo);
        jj::tests::git_stdout(repo, &["rev-parse", "HEAD"])
            .trim()
            .to_owned()
    };
    let first = commit("checks:\n  unit:\n    command: echo first\n");
    let recorded = commit(
        "checks:\n  unit:\n    command: echo recorded\n  future:\n    command: echo future\n    when: landing\n",
    );
    let origin = fixture._root.path().join("origin");
    let origin = origin.to_str().unwrap();
    git(&["clone", "-q", "--bare", ".", origin], repo);
    git(&["remote", "add", "origin", origin], repo);
    let env = jj::environment_with_binary(bin, &fixture.orch.config_dir);
    let store = fixture.store();
    jj::ensure_project_store_with_default(&env, &store, repo, Some("main")).unwrap();
    let record = || {
        let tip = jj::fetch_origin_observation(&store, "main")
            .unwrap()
            .unwrap();
        jj::record_default_origin_observation(&env, &store, "main", &tip).unwrap();
        tip
    };
    assert_eq!(record(), recorded);

    let broken = commit("checks: [\n");
    let declared = declared_checks(&fixture.orch, "p").await.unwrap();
    assert_eq!(
        (declared.branch.as_str(), declared.commit.as_str()),
        ("main", recorded.as_str())
    );
    assert_eq!(declared.checks["unit"].command, "echo recorded");
    assert_eq!(declared.local_error, None);
    assert!(declared.unsupported_declarations.contains_key("future"));
    assert_eq!(
        declared.local_unsupported_declarations.as_ref(),
        Some(&declared.unsupported_declarations)
    );

    let explicit = declared_checks_at_branch(&fixture.orch, "p", repo, &first)
        .await
        .unwrap();
    assert_eq!(explicit.commit, first);
    assert_eq!(explicit.checks["unit"].command, "echo first");

    git(&["push", "-q", "origin", "main"], repo);
    assert_eq!(record(), broken);
    std::fs::write(&config, "checks:\n  unit:\n    command: echo local\n").unwrap();
    let error = declared_checks(&fixture.orch, "p").await.err().unwrap();
    assert!(error.contains(&broken), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_workspace_settings_edits_land_unless_they_change_the_same_key() {
    use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
    let fixture = unversioned_fixture().await;
    let orch = &fixture.orch;
    let principal = PrincipalRef::Machine {
        device_id: "settings-test".into(),
    };
    let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
    store
        .transaction(
            store.snapshot().unwrap().sha(),
            &principal,
            "seed",
            &[StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: b"# kept\nsetupCommands: [seed]\n".to_vec(),
            }],
        )
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE projects SET config_source = 'workspace' WHERE id = 'p'",
            (),
        )
        .await
        .unwrap();
    let context = || ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, "p");
    type Edit = fn(&mut ProjectSettingsFile);
    let race = |contexts: [ProjectSourceContext; 2], edits: [Edit; 2]| {
        let runtime = tokio::runtime::Handle::current();
        let barrier = std::sync::Barrier::new(2);
        cairn_platform::runtime_regions::hand_off_and_block(|| {
            std::thread::scope(|scope| {
                let writers: Vec<_> = contexts
                    .iter()
                    .zip(edits)
                    .map(|(context, edit)| {
                        let (runtime, barrier, principal) = (&runtime, &barrier, &principal);
                        scope.spawn(move || {
                            let _runtime = runtime.enter();
                            let prepared =
                                prepare_project_settings(&context.source(), |settings| {
                                    edit(settings);
                                    Ok(())
                                })
                                .unwrap();
                            barrier.wait();
                            publish_workspace_settings(orch, context, principal, prepared)
                        })
                    })
                    .collect();
                writers
                    .into_iter()
                    .map(|writer| writer.join().unwrap())
                    .collect::<Vec<_>>()
            })
        })
    };
    let commits = || {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(store.snapshot().unwrap().repo_path())
            .args(["rev-list", "--count", "refs/heads/config"])
            .output()
            .unwrap();
        String::from_utf8(out.stdout)
            .unwrap()
            .trim()
            .parse::<u32>()
            .unwrap()
    };
    let settings = || {
        let head = store.snapshot().unwrap();
        cairn_core::config::project_settings::load_project_settings_read_only(
            &ProjectConfigSource::Workspace { snapshot: &head },
        )
    };

    let before = commits();
    let different_keys: [Edit; 2] = [
        |s| s.setup_commands = Some(vec!["first".into()]),
        |s| s.default_branch = Some("develop".into()),
    ];
    let outcomes = race(
        [context().await.unwrap(), context().await.unwrap()],
        different_keys,
    );
    assert!(outcomes.iter().all(Result::is_ok), "{outcomes:?}");
    assert_eq!(commits(), before + 2);
    let both = settings();
    assert_eq!(both.setup_commands.unwrap(), ["first"]);
    assert_eq!(both.default_branch.as_deref(), Some("develop"));
    let head = store.snapshot().unwrap();
    assert!(head
        .file("config.yaml")
        .unwrap()
        .unwrap()
        .starts_with(b"# kept\n"));

    let same_key: [Edit; 2] = [
        |s| s.setup_commands = Some(vec!["one".into()]),
        |s| s.setup_commands = Some(vec!["two".into()]),
    ];
    let outcomes = race(
        [context().await.unwrap(), context().await.unwrap()],
        same_key,
    );
    let refusals: Vec<_> = outcomes.iter().filter_map(|o| o.as_ref().err()).collect();
    assert_eq!(refusals.len(), 1, "{outcomes:?}");
    assert!(
        refusals[0].starts_with("Refused: setupCommands changed"),
        "{}",
        refusals[0]
    );
    let winner = if outcomes[0].is_ok() { "one" } else { "two" };
    assert_eq!(settings().setup_commands.unwrap(), [winner]);
    assert_eq!(commits(), before + 3);
}
