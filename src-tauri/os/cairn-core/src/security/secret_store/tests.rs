use cairn_secret_store::custody::MemoryCustody;
use cairn_secret_store::StoreState;

use super::*;

fn lost_key_store(home: &std::path::Path) -> SealedFileStore {
    let custody = Arc::new(MemoryCustody::new());
    drop(SealedFileStore::open(
        home,
        custody.clone(),
        DEFAULT_DEADLINE,
    ));
    custody.forget();
    let store = SealedFileStore::open(home, custody, DEFAULT_DEADLINE);
    assert_eq!(store.state(), StoreState::KeyLost);
    store
}

#[tokio::test]
async fn an_opened_store_without_its_key_is_unavailable_for_the_slot_list() {
    use crate::object_storage::{eligible_backend_slots_in, EligibleSlots};
    let home = tempfile::tempdir().unwrap();
    let store = lost_key_store(home.path());
    let db = Arc::new(
        cairn_core_base::storage::LocalDb::open_migrated_for_test(home.path().join("slots.db"))
            .await
            .unwrap(),
    );
    let listed = eligible_backend_slots_in(&db, None, unavailable_in(&store))
        .await
        .unwrap();
    assert!(
        matches!(&listed, EligibleSlots::Unavailable(reason) if reason.contains("key is lost")),
        "{listed:?}"
    );
    reset_after_key_loss(&store).unwrap();
    assert_eq!(
        eligible_backend_slots_in(&db, None, unavailable_in(&store))
            .await
            .unwrap(),
        EligibleSlots::Ready(Vec::new())
    );
}

const MODEL: &str = "migrated-model";
const LIMIT: Duration = Duration::from_secs(30);

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + LIMIT;
    while !done() {
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn private_home() -> (std::path::PathBuf, std::path::PathBuf) {
    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap().keep();
    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    // WHY: a non-empty agy-home under CAIRN_HOME installs the agy provider, and every test process
    // in one runner invocation shares the runner's CAIRN_HOME.
    std::env::set_var("CAIRN_HOME", &home);
    (root, home)
}

async fn orchestrator_at(
    home: std::path::PathBuf,
    root: &std::path::Path,
) -> crate::orchestrator::Orchestrator {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    let db = LocalDb::open_migrated_for_test(root.join("orch.db"))
        .await
        .unwrap();
    let search = SearchIndex::open_or_create(root.join("search")).unwrap();
    crate::orchestrator::OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), Arc::new(search))),
        Arc::new(TestServicesBuilder::new().build()),
        home,
        crate::surface_testing::surface_ports(),
    )
    .catalog_rediscovery(true)
    .build()
}

fn open_provider_store(
    home: &std::path::Path,
    provenance: impl Fn() -> Result<(), String> + Send + Sync + 'static,
) {
    let source = crate::credentials::ProviderCredentialSource::new(
        home.to_path_buf(),
        Box::new(move || {
            provenance()?;
            Ok(super::super::broker::store::from_installation(
                "first-start-test".into(),
                cairn_secret_store::Via::Migration,
            ))
        }),
    )
    .with_lease_wait(Duration::from_millis(100));
    assert!(migration::TEST_PROVIDER.set(source).is_ok());
    let store = SealedFileStore::open(home, Arc::new(MemoryCustody::new()), DEFAULT_DEADLINE);
    store.govern(&migration::sources());
    assert!(STORE.set(Arc::new(store)).is_ok());
}

async fn logins_become_readable(orch: &crate::orchestrator::Orchestrator) {
    use crate::orchestrator::ProviderReadiness;
    let mut readiness = orch.provider_readiness();
    tokio::time::timeout(
        LIMIT,
        readiness.wait_for(|now| *now == ProviderReadiness::Logins),
    )
    .await
    .expect("the logins are readable")
    .unwrap();
}

async fn legacy_provider_home(
    provenance: impl Fn() -> Result<(), String> + Send + Sync + 'static,
) -> (crate::orchestrator::Orchestrator, String) {
    use crate::credentials::store::save_credential_store;
    use crate::credentials::{
        ApiProvider, CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth,
    };
    use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode};
    use axum::response::IntoResponse;

    let (root, home) = private_home();
    let key = format!("synthetic-provider-{}", uuid::Uuid::new_v4());

    let bearer = format!("Bearer {key}");
    let models = move |headers: HeaderMap| {
        let signed_in = headers
            .get(AUTHORIZATION)
            .is_some_and(|value| value.as_bytes() == bearer.as_bytes());
        async move {
            if signed_in {
                axum::Json(serde_json::json!({"data": [{"id": MODEL}]})).into_response()
            } else {
                StatusCode::UNAUTHORIZED.into_response()
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let app = axum::Router::new().route("/v1/models", axum::routing::get(models));
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut legacy = crate::orchestrator::provider_test_key_store();
    legacy.accounts.clear();
    let auth = ProviderAuth::custom_endpoint(
        &endpoint,
        CustomProtocol::OpenAiChatCompletions,
        Some(&key),
        &[],
        CustomModelPolicy::Discover,
        CustomSampling::default(),
        32_768,
    )
    .unwrap();
    let account = legacy.add_account(ApiProvider::Custom, "Local".into(), auth, None, 0);
    save_credential_store(&home, &legacy).unwrap();

    open_provider_store(&home, provenance);
    let orch = orchestrator_at(home, &root).await;
    assert!(orch.provider_metadata().is_err(), "the home starts legacy");
    assert!(orch.get_model_catalog().is_empty());
    let provider = cairn_models::types::catalog::custom_key(&account.id);
    (orch, provider)
}

async fn offers_the_migrated_model(orch: &crate::orchestrator::Orchestrator, provider: &str) {
    let offered = || {
        orch.get_model_catalog()
            .into_iter()
            .find(|entry| entry.backend == provider)
    };
    until("the migrated model is offered", || {
        offered().is_some_and(|entry| !entry.models.is_empty())
    })
    .await;
    let entry = offered().unwrap();
    assert_eq!(entry.error, None);
    assert_eq!(
        entry
            .models
            .iter()
            .map(|model| model.id.as_str())
            .collect::<Vec<_>>(),
        [MODEL]
    );
    assert_eq!(orch.enabled_providers(), [provider]);
    assert!(
        saved_ladder(orch).is_empty(),
        "no provider with shipped models is installed"
    );
}

fn saved_settings(orch: &crate::orchestrator::Orchestrator) -> serde_yaml::Value {
    std::fs::read_to_string(orch.config_dir.join("settings.yaml"))
        .ok()
        .and_then(|text| serde_yaml::from_str(&text).ok())
        .unwrap_or_default()
}

fn saved_ladder(orch: &crate::orchestrator::Orchestrator) -> Vec<serde_yaml::Value> {
    saved_settings(orch)["models"]["ladder"]
        .as_sequence()
        .cloned()
        .expect("the model ladder was converted")
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_start_offers_the_models_of_a_provider_it_migrates() {
    let (orch, provider) = legacy_provider_home(|| Ok(())).await;
    orch.spawn_process_sweep();
    offers_the_migrated_model(&orch, &provider).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_on_a_fresh_home_settles_empty_provider_settings() {
    let (root, home) = private_home();
    open_provider_store(&home, || Err("there is nothing to move".into()));
    let orch = orchestrator_at(home.clone(), &root).await;
    let discovered = Arc::new(Mutex::new(Vec::new()));
    let discovering = discovered.clone();
    orch.catalog_discovery.stub_for_test(move |provider, _| {
        lock(&discovering).push(provider.to_string());
        (Vec::new(), None)
    });

    orch.spawn_process_sweep();
    logins_become_readable(&orch).await;
    until("discovery runs", || !lock(&discovered).is_empty()).await;
    assert!(lock(&discovered).iter().all(|name| name == "inference"));
    assert_eq!(
        saved_settings(&orch)["enabledProviders"],
        serde_yaml::Value::Sequence(Vec::new())
    );
    assert!(saved_ladder(&orch).is_empty());
    assert_eq!(outstanding_migrations().unwrap(), []);
    for file in ["credentials.yaml", "provider-accounts.yaml"] {
        assert!(!home.join(file).exists(), "{file} waits for an account");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_move_retries_itself_while_another_source_waits_on_a_person() {
    use crate::orchestrator::ProviderReadiness;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Prompt {
        asked: mpsc::Sender<()>,
        answer: Mutex<mpsc::Receiver<()>>,
    }
    impl LegacySource for Prompt {
        fn name(&self) -> &'static str {
            "prompt"
        }
        fn families(&self) -> &'static [cairn_secret_store::Family] {
            &[cairn_secret_store::Family::Mcp]
        }
        fn list(&self) -> Result<cairn_secret_store::Listing, Unavailable> {
            let _ = self.asked.send(());
            let _ = lock(&self.answer).recv();
            Ok(cairn_secret_store::Listing::NoStore)
        }
        fn read(&self, _: &cairn_secret_store::LegacyEntry) -> cairn_secret_store::LegacyRead {
            unreachable!()
        }
        fn retire(&self, _: &[cairn_secret_store::Moved]) -> Vec<Result<(), String>> {
            unreachable!()
        }
    }

    let (asked, prompted) = mpsc::channel();
    let (answer, answered) = mpsc::channel();
    let prompt = Prompt {
        asked,
        answer: Mutex::new(answered),
    };
    assert!(migration::TEST_OTHER.set(Box::new(prompt)).is_ok());
    let refused = Arc::new(AtomicBool::new(true));
    let refusing = refused.clone();
    let (orch, provider) = legacy_provider_home(move || {
        if refusing.load(Ordering::SeqCst) {
            return Err("not yet".into());
        }
        Ok(())
    })
    .await;
    let renewing = crate::credentials::lease::acquire_credential_lease(
        &orch.config_dir,
        "identity-store",
        Duration::ZERO,
    )
    .unwrap();

    orch.spawn_process_sweep();
    tokio::task::spawn_blocking(move || prompted.recv_timeout(LIMIT))
        .await
        .unwrap()
        .expect("the other source waits");
    let left = || outstanding_migrations().unwrap();
    until("the first provider attempt finds the lease busy", || {
        left().iter().any(|left| {
            left.source == "credentials.yaml"
                && matches!(&left.state, OutstandingState::Unlisted(Some(_)))
        })
    })
    .await;
    drop(renewing);
    until("a retry gets the lease and fails to read", || {
        left()
            .iter()
            .any(|left| matches!(&left.state, OutstandingState::Failed(_)))
    })
    .await;
    let settings = saved_settings(&orch);
    for key in ["enabledProviders", "models"] {
        assert!(settings.get(key).is_none(), "{key} waits for the accounts");
    }
    assert_eq!(
        *orch.provider_readiness().borrow(),
        ProviderReadiness::Unavailable
    );

    refused.store(false, Ordering::SeqCst);
    offers_the_migrated_model(&orch, &provider).await;
    logins_become_readable(&orch).await;
    assert!(!provider_move_unfinished(), "nothing is left to retry");
    assert_eq!(
        lock(&OTHERS_RUNNER).again,
        None,
        "no retry asked the other source again"
    );
    assert!(
        left().iter().any(|left| left.source == "prompt"
            && matches!(left.state, OutstandingState::Listing { .. })),
        "the other source is still waiting"
    );
    drop(answer);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_with_a_locked_store_settles_providers_and_discovers_without_it() {
    use crate::orchestrator::ProviderReadiness;

    let (root, home) = private_home();
    std::fs::write(home.join("settings.yaml"), "activeBackend: codex\n").unwrap();
    let custody = Arc::new(MemoryCustody::new());
    custody.set_unavailable(Some("locked"));
    let store = SealedFileStore::open(&home, custody.clone(), DEFAULT_DEADLINE);
    assert!(matches!(store.state(), StoreState::Locked(_)));
    assert!(STORE.set(Arc::new(store)).is_ok());
    let orch = orchestrator_at(home, &root).await;
    let discovered = Arc::new(Mutex::new(Vec::new()));
    let discovering = discovered.clone();
    orch.catalog_discovery.stub_for_test(move |provider, _| {
        lock(&discovering).push(provider.to_string());
        (Vec::new(), None)
    });

    orch.spawn_process_sweep();
    until("discovery runs without the store", || {
        lock(&discovered).len() == 2
    })
    .await;
    assert_eq!(*lock(&discovered), ["codex", "inference"]);
    let mut readiness = orch.provider_readiness();
    let reached = tokio::time::timeout(
        LIMIT,
        readiness.wait_for(|now| *now != ProviderReadiness::Unavailable),
    )
    .await
    .unwrap()
    .map(|now| *now)
    .unwrap();
    assert_eq!(reached, ProviderReadiness::Accounts);
    assert_eq!(orch.enabled_providers(), ["codex"]);
    let ladder = saved_ladder(&orch);
    assert!(!ladder.is_empty());
    for rung in &ladder {
        let rung = serde_yaml::to_string(rung).unwrap();
        assert!(rung.contains("codex"), "{rung}");
    }

    custody.set_unavailable(None);
    outstanding_migrations().expect("the key can be read");
    tokio::time::timeout(
        LIMIT,
        readiness.wait_for(|now| *now == ProviderReadiness::Logins),
    )
    .await
    .expect("the store opening is reported")
    .unwrap();
    until("discovery runs again with the logins", || {
        lock(&discovered).len() == 4
    })
    .await;
}

#[test]
fn a_lost_key_is_a_workspace_hold_reset_only_from_the_desktop() {
    let home = tempfile::tempdir().unwrap();
    let store = lost_key_store(home.path());
    let record = store.health().unwrap();
    let hold = hold_for(&record, record.opened_at).unwrap();
    assert_eq!(hold.project_id, None);
    assert_eq!(hold.override_label.as_deref(), Some(RESET_LABEL));
    assert!(
        hold.reason.contains("reset the secret store"),
        "{}",
        hold.reason
    );

    struct Silent;
    impl EventEmitter for Silent {
        fn emit(&self, _event: &str, _payload: serde_json::Value) -> Result<(), String> {
            Ok(())
        }
        fn emit_empty(&self, _event: &str) -> Result<(), String> {
            Ok(())
        }
    }
    let health = Health {
        _emitter: Arc::new(Silent),
    };
    assert_eq!(health.override_hold(&hold.id).unwrap_err(), DESKTOP_ONLY);
    assert_eq!(store.state(), StoreState::KeyLost);

    reset_after_key_loss(&store).unwrap();
    assert_eq!(store.state(), StoreState::Ready);
    let released = hold_for(&store.health().unwrap(), record.opened_at).unwrap();
    assert!(released.released_at.is_some());
    assert_eq!(released.override_label, None, "no reset once resolved");
    assert!(reset_after_key_loss(&store).is_err());
}

#[test]
fn the_recovery_notice_opens_releases_and_reopens() {
    let mut state = None;
    use RecoveryCodeConfirmation::*;
    let opened = recovery_notice(&mut state, Missing, 100).unwrap();
    assert_eq!(opened.id, RECOVERY_HOLD);
    assert_eq!(opened.override_label.as_deref(), Some(RECOVERY_LABEL));
    assert_eq!(
        recovery_notice(&mut state, Pending, 150).unwrap().opened_at,
        100,
        "stays one notice while open"
    );
    let pending = recovery_notice(&mut state, Pending, 160).unwrap();
    assert!(pending.reason.contains("not confirmed as saved"));
    assert!(pending.released_at.is_none());
    let released = recovery_notice(&mut state, Confirmed, 200).unwrap();
    assert_eq!(released.released_at, Some(200));
    assert_eq!(released.override_label, None);
    assert!(recovery_notice(&mut state, Confirmed, 201 + RECENT_WINDOW_SECS).is_none());
    let reopened = recovery_notice(&mut state, Pending, 300 + RECENT_WINDOW_SECS).unwrap();
    assert_eq!(reopened.opened_at, 300 + RECENT_WINDOW_SECS);
    assert!(recovery_notice(&mut None, NotRecorded, 1).is_none());
}

#[test]
fn the_migration_notice_names_what_is_left_and_releases_when_nothing_is() {
    let left = |label: &str, state| Outstanding {
        source: "keychain",
        label: Some(label.into()),
        state,
    };
    let stalled = std::time::Instant::now()
        .checked_sub(DEFAULT_DEADLINE)
        .unwrap();
    let ordinary = [
        left("queued", OutstandingState::Waiting),
        left(
            "in progress",
            OutstandingState::Reading {
                since: std::time::Instant::now(),
            },
        ),
        left("being removed", OutstandingState::OriginalRemains(None)),
    ];
    assert_eq!(
        migration_reason(&ordinary, &[]),
        None,
        "progress is no notice"
    );

    let reason = migration_reason(
        &[
            left("KEY for linear", OutstandingState::Failed("denied".into())),
            left(
                "KEY for github",
                OutstandingState::Reading { since: stalled },
            ),
        ],
        &["notion".into()],
    )
    .unwrap();
    for named in ["KEY for linear", "KEY for github", "notion"] {
        assert!(reason.contains(named), "{reason}");
    }

    let listing = |since, last_error: Option<&str>| {
        migration_reason(
            &[Outstanding {
                source: "keychain",
                label: None,
                state: OutstandingState::Listing {
                    since,
                    last_error: last_error.map(str::to_string),
                },
            }],
            &[],
        )
    };
    let now = std::time::Instant::now();
    assert_eq!(listing(now, None), None);
    assert!(listing(now, Some("locked")).unwrap().contains("locked"));
    assert!(listing(stalled, None)
        .unwrap()
        .contains("approve its prompt"));

    let mut state = None;
    let opened = migration_notice(&mut state, Some(reason), 100).unwrap();
    assert_eq!(opened.override_label.as_deref(), Some(RETRY_LABEL));
    let fewer = migration_notice(&mut state, Some("one left".into()), 150).unwrap();
    assert_eq!((fewer.opened_at, fewer.reason.as_str()), (100, "one left"));
    let released = migration_notice(&mut state, None, 200).unwrap();
    assert_eq!(
        (released.released_at, released.override_label),
        (Some(200), None)
    );
    assert!(migration_notice(&mut state, None, 201 + RECENT_WINDOW_SECS).is_none());
}

#[tokio::test]
async fn a_source_that_blocks_on_async_work_holds_up_only_its_own_thread() {
    static TEST_RUNNER: Mutex<Runner> = Mutex::new(Runner {
        active: false,
        again: None,
    });
    const LIMIT: Duration = Duration::from_secs(30);
    let runtime = tokio::runtime::Handle::current();
    let (answer, answered) = watch::channel(false);
    let (passed, mut passes) = tokio::sync::mpsc::unbounded_channel();
    let (announced, mut announcements) = tokio::sync::mpsc::unbounded_channel();
    let stalled = Arc::new(Mutex::new(None));
    let reading = stalled.clone();
    let pass = move |retry| {
        let mut answered = answered.clone();
        *lock(&reading) = Some("waiting".to_string());
        runtime
            .block_on(async { answered.wait_for(|done| *done).await.map(|_| ()) })
            .unwrap();
        *lock(&reading) = None;
        passed.send(retry).unwrap();
    };
    run_passes(&TEST_RUNNER, false, pass, || {
        watch_for_stalls(
            Duration::from_millis(5),
            move || lock(&stalled).clone(),
            move || {
                let _ = announced.send(());
            },
        )
    });
    run_passes(&TEST_RUNNER, true, |_| unreachable!(), || unreachable!());
    tokio::time::timeout(LIMIT, announcements.recv())
        .await
        .expect("the stall is announced")
        .unwrap();
    assert!(passes.try_recv().is_err());

    answer.send(true).unwrap();
    for retry in [false, true] {
        let ran = tokio::time::timeout(LIMIT, passes.recv()).await.unwrap();
        assert_eq!(ran, Some(retry));
    }
}

#[test]
fn a_stall_that_begins_before_the_watcher_runs_is_announced_once() {
    let (checked, events) = mpsc::channel();
    let announced = checked.clone();
    let _running = watch_for_stalls(
        Duration::from_millis(1),
        move || {
            let _ = checked.send("checked");
            Some("waiting".to_string())
        },
        move || {
            let _ = announced.send("announced");
        },
    )
    .expect("the watcher starts");
    let seen: Vec<_> = (0..4)
        .map(|_| events.recv_timeout(Duration::from_secs(30)).unwrap())
        .collect();
    assert_eq!(seen, ["checked", "announced", "checked", "checked"]);
}

#[test]
fn a_locked_key_offers_another_try_and_ages_out_once_released() {
    let record = HealthRecord {
        id: "h".into(),
        kind: HealthKind::Locked,
        reason: "keychain did not answer".into(),
        opened_at: 100,
        released_at: None,
    };
    let hold = hold_for(&record, 200).unwrap();
    assert_eq!(hold.override_label.as_deref(), Some(RETRY_LABEL));
    for told in [
        "Sign-ins",
        "keychain did not answer",
        "continue by themselves",
    ] {
        assert!(hold.reason.contains(told), "{}", hold.reason);
    }
    let released = HealthRecord {
        released_at: Some(200),
        ..record
    };
    assert_eq!(hold_for(&released, 300).unwrap().override_label, None);
    assert!(hold_for(&released, 201 + RECENT_WINDOW_SECS).is_none());
}

#[test]
fn a_credential_stops_a_move_only_while_it_may_still_be_waiting() {
    use cairn_secret_store::{Outstanding, OutstandingState};

    let entry = |label: Option<&str>, state| Outstanding {
        source: "an old place",
        label: label.map(str::to_string),
        state,
    };
    let left = super::sort_credentials(vec![
        entry(None, OutstandingState::Unlisted(None)),
        entry(None, OutstandingState::Unlisted(Some("locked".into()))),
        entry(Some("waits"), OutstandingState::Waiting),
        entry(Some("denied"), OutstandingState::Failed("denied".into())),
        entry(Some("again"), OutstandingState::NeedsReentry("not text")),
        entry(Some("copied"), OutstandingState::OriginalRemains(None)),
    ]);
    assert_eq!(
        left.waiting,
        [
            "everything in an old place",
            "everything in an old place (locked)",
            "waits",
            "denied (denied)",
        ]
    );
    assert_eq!(left.enter_again, ["again"]);
    assert_eq!(left.originals, ["copied"]);
}
