pub use super::testing::*;
use super::*;
use crate::config::project_source::live_config_path;
use std::sync::Arc;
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
/// A default change that cannot get the store guard refuses before anything
/// is written: not the row, not the config file, not the settings that rode
/// along with it.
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
/// A base preparation that holds the guard reads one default for its whole
/// critical section: a concurrent default change waits for the guard and lands
/// only after the preparation releases it.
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
    // Give the writer every chance to run ahead of the preparation.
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
/// The guard is not reentrant: a caller that already holds it (a write batch
/// with file targets) lends it, and the change completes inside that hold.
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
/// A versioned checkout cannot be changed through the direct settings writer.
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
/// A stored default may follow a reviewed declaration without rewriting it.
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
/// A held guard on another store does not stand in for this project's guard.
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
/// The desktop settings path changes the stored default and rewrites a
/// declaration only where one exists, since a declared value wins.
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

    let declared = crate::projects::declared_checks(&fixture.orch, "p")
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

/// Two Workspace settings edits planned on the same store commit, as two
/// writers that read it at once: edits to different keys both land as their
/// own commits; edits to one key leave the first and refuse the second.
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
    // Two writers whose edits are planned on the same commit, then released
    // together on real threads: one wins the compare-and-swap and the other
    // re-plans onto its commit.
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
        crate::config::project_settings::load_project_settings_read_only(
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
