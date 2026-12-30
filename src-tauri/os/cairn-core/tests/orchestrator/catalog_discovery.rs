use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::extract::State;
use axum::http::{StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use cairn_core::credentials::{
    ApiProvider, CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth,
};
use cairn_core::internal::backends::openrouter::models::discover_catalog_from;
use cairn_core::internal::orchestrator::catalog_discovery::{Discovered, DiscoveryTiming};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::UpdateSettings;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{CapturingEmitter, MockEventEmitter, TestServicesBuilder};
use cairn_core_base::storage::SearchIndex;
use cairn_models::discovery::DiscoveryFailure;
use cairn_models::interface::DiscoveryActivity;
use cairn_models::types::catalog::{claude_models, DiscoveredModel, ProviderModelCatalog};
use serde_json::json;

const SOON: Duration = Duration::from_millis(60);
const NEVER: Duration = Duration::from_secs(600);
const STUBBED: &str = "openrouter";

fn timing(listing: &[Duration], partial: &[Duration]) -> DiscoveryTiming {
    DiscoveryTiming {
        limit: Duration::from_secs(20),
        listing: listing.to_vec(),
        partial: partial.to_vec(),
    }
}

async fn orchestrator_with(services: TestServicesBuilder) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let db = cairn_core_base::storage::migrated_test_db("catalog-discovery").await;
    let state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    let orch = Orchestrator::builder(
        state,
        Arc::new(services.build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .catalog_rediscovery(true)
    .build();
    orch.catalog_discovery
        .set_timing_for_test(timing(&[SOON], &[NEVER]));
    orch
}

async fn orchestrator() -> Orchestrator {
    orchestrator_with(TestServicesBuilder::new()).await
}

fn enable(orch: &Orchestrator, providers: &[&str]) {
    orch.store_settings_unchecked_for_test(UpdateSettings {
        enabled_providers: Some(providers.iter().map(|key| key.to_string()).collect()),
        ..Default::default()
    });
}

fn add(orch: &Orchestrator, provider: ApiProvider, auth: ProviderAuth) -> String {
    let mut store = orch.get_credential_store().unwrap_or_else(|| {
        cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir)
    });
    let account = store.add_account(provider, "Local".into(), auth, None, 0);
    orch.save_credential_store(store).unwrap();
    account.id
}

fn add_custom(orch: &Orchestrator, base_url: &str) -> String {
    let id = add(
        orch,
        ApiProvider::Custom,
        ProviderAuth::custom_endpoint(
            base_url,
            CustomProtocol::OpenAiChatCompletions,
            None,
            &[],
            CustomModelPolicy::Discover,
            CustomSampling::default(),
            32_768,
        )
        .unwrap(),
    );
    cairn_models::types::catalog::custom_key(&id)
}

fn entry(orch: &Orchestrator, provider: &str) -> Option<ProviderModelCatalog> {
    orch.get_model_catalog()
        .into_iter()
        .find(|entry| entry.backend == provider)
}

fn ids(orch: &Orchestrator, provider: &str) -> Vec<String> {
    entry(orch, provider)
        .map(|entry| entry.models.into_iter().map(|model| model.id).collect())
        .unwrap_or_default()
}

fn model(id: &str) -> DiscoveredModel {
    let mut model = claude_models().remove(0);
    model.id = id.into();
    model.model = id.into();
    model
}

async fn until(what: &str, mut ready: impl FnMut() -> bool) {
    for _ in 0..1_000 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("never saw {what}");
}

async fn refresh(orch: &Orchestrator, provider: &str) -> ProviderModelCatalog {
    let (orch, provider) = (orch.clone(), provider.to_string());
    tokio::task::spawn_blocking(move || orch.refresh_provider_model_catalog_blocking(&provider))
        .await
        .unwrap()
}

fn retrying(orch: &Orchestrator, provider: &str) -> bool {
    matches!(
        orch.catalog_discovery.activity(provider),
        Some(DiscoveryActivity::Retrying { .. })
    )
}

type Answer = Arc<dyn Fn(&str) -> Response + Send + Sync>;

async fn serve(listener: tokio::net::TcpListener, answer: Answer) {
    async fn respond(State(answer): State<Answer>, uri: Uri) -> Response {
        answer(&uri.to_string())
    }
    let app = axum::Router::new().fallback(respond).with_state(answer);
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
}

async fn listen() -> (tokio::net::TcpListener, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    (listener, base)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_unreachable_at_boot_recovers_with_no_outside_trigger() {
    for ollama in [false, true] {
        let emitter = Arc::new(CapturingEmitter::new());
        let orch =
            orchestrator_with(TestServicesBuilder::new().with_emitter(emitter.clone())).await;
        let (reserved, base) = listen().await;
        let address = reserved.local_addr().unwrap();
        drop(reserved);
        let provider = if ollama {
            add(
                &orch,
                ApiProvider::Ollama,
                ProviderAuth::BaseUrl { url: base.clone() },
            );
            "ollama".to_string()
        } else {
            add_custom(&orch, &format!("{base}/v1"))
        };
        enable(&orch, &[&provider]);
        if ollama {
            orch.store_settings_unchecked_for_test(UpdateSettings {
                embedding_model: Some(Some("ollama/local-model".into())),
                ..Default::default()
            });
        }
        let announced = || {
            emitter
                .events_named("config-changed")
                .iter()
                .filter(|event| event["entity_type"] == "model_catalog")
                .count()
        };

        let boot = orch.clone();
        tokio::task::spawn_blocking(move || boot.refresh_model_catalog())
            .await
            .unwrap();
        let failed = entry(&orch, &provider).unwrap();
        assert!(failed.models.is_empty() && failed.error.is_some());
        assert_eq!(announced(), 1);

        let embedded = Arc::new(AtomicUsize::new(0));
        let counted = embedded.clone();
        let listener = tokio::net::TcpListener::bind(address).await.unwrap();
        serve(
            listener,
            Arc::new(move |path| {
                axum::Json(match path {
                    "/v1/models" => json!({"data": [{"id": "local-model"}]}),
                    "/api/tags" => json!({"models": [{"name": "local-model"}]}),
                    "/api/show" => json!({"capabilities": ["embedding"]}),
                    _ => {
                        counted.fetch_add(1, Ordering::SeqCst);
                        json!({})
                    }
                })
                .into_response()
            }),
        )
        .await;

        until("the models appear", || {
            ids(&orch, &provider) == ["local-model"]
        })
        .await;
        until("the refresh is announced", || announced() == 2).await;
        let recovered = entry(&orch, &provider).unwrap();
        assert_eq!(recovered.error, None);
        assert!(recovered.refreshed_at.is_some());
        until("discovery is idle", || {
            orch.catalog_discovery.activity(&provider).is_none()
        })
        .await;
        if ollama {
            until("embedding setup is retried", || {
                embedded.load(Ordering::SeqCst) > 0
            })
            .await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_refresh_that_kept_an_older_list_recovers_and_logs_once() {
    const TARGET: &str = "cairn_core::orchestrator::catalog_discovery";
    cairn_core::log_capture::capture_log(TARGET);
    let orch = orchestrator().await;
    let provider = "custom:acc_logged";
    enable(&orch, &[provider]);
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = runs.clone();
    orch.catalog_discovery.stub_for_test(move |_, _| {
        match counted.fetch_add(1, Ordering::SeqCst) {
            0 => (vec![model("old")], None),
            1..=4 => (
                Vec::new(),
                Some(DiscoveryFailure::transient("connection refused")),
            ),
            _ => (vec![model("new")], None),
        }
    });
    refresh(&orch, provider).await;
    let kept = refresh(&orch, provider).await;
    assert_eq!(kept.models[0].id, "old");
    assert!(kept.refreshed_at.is_some() && kept.error.is_some());
    until("the newer list", || ids(&orch, provider) == ["new"]).await;
    let lines = cairn_core::log_capture::captured_log(TARGET)
        .into_iter()
        .filter(|line| line.contains(provider))
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].contains("connection refused"), "{lines:?}");
    assert!(lines[1].contains("recovered"), "{lines:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_status_decides_whether_and_when_discovery_is_retried() {
    for (status, retries) in [(401, false), (503, true), (429, false)] {
        let orch = orchestrator().await;
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        let (listener, base) = listen().await;
        serve(
            listener,
            Arc::new(move |_| {
                counted.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::from_u16(status).unwrap(),
                    [("retry-after", if status == 429 { "300" } else { "0" })],
                    "{}",
                )
                    .into_response()
            }),
        )
        .await;
        let provider = add_custom(&orch, &format!("{base}/v1"));
        enable(&orch, &[&provider]);
        refresh(&orch, &provider).await;
        if retries {
            until("a retry", || requests.load(Ordering::SeqCst) > 1).await;
            continue;
        }
        match (status, orch.catalog_discovery.activity(&provider)) {
            (429, Some(DiscoveryActivity::Retrying { at })) => {
                assert!(at > chrono::Utc::now().timestamp() + 200);
            }
            (401, None) => {}
            other => panic!("{other:?}"),
        }
        tokio::time::sleep(SOON * 6).await;
        assert_eq!(requests.load(Ordering::SeqCst), 1, "{status}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_image_record_keeps_the_models_and_waits_for_the_slow_schedule() {
    let (listener, base) = listen().await;
    let listings = Arc::new(AtomicUsize::new(0));
    let records = Arc::new(AtomicUsize::new(0));
    let (listed, read) = (listings.clone(), records.clone());
    serve(
        listener,
        Arc::new(move |path| match path {
            "/models" => {
                listed.fetch_add(1, Ordering::SeqCst);
                axum::Json(json!({"data": [{"id": "maker/chat"}]})).into_response()
            }
            "/images/models" => {
                axum::Json(json!({"data": [{"id": "maker/draw", "name": "Draw"}]})).into_response()
            }
            "/images/models/maker/draw/endpoints" => {
                read.fetch_add(1, Ordering::SeqCst);
                StatusCode::BAD_GATEWAY.into_response()
            }
            _ => axum::Json(json!({"data": []})).into_response(),
        }),
    )
    .await;
    let orch = orchestrator().await;
    orch.catalog_discovery
        .set_timing_for_test(timing(&[SOON], &[SOON, NEVER]));
    enable(&orch, &[STUBBED]);
    orch.catalog_discovery
        .stub_for_test(move |_, deadline| discover_catalog_from(&base, &[], deadline));

    let first = refresh(&orch, STUBBED).await;
    assert!(first.error.unwrap().contains("image models unavailable"));
    until("the one quick retry", || {
        records.load(Ordering::SeqCst) == 2
    })
    .await;
    until("the slow wait", || retrying(&orch, STUBBED)).await;
    tokio::time::sleep(SOON * 8).await;
    assert_eq!(records.load(Ordering::SeqCst), 2);
    assert_eq!(listings.load(Ordering::SeqCst), 2);
    assert!(ids(&orch, STUBBED).contains(&"maker/chat".to_string()));
}

#[test]
fn the_shipped_schedule_slows_far_more_for_a_partial_failure() {
    let timing = DiscoveryTiming::default();
    assert_eq!(timing.limit, Duration::from_secs(90));
    assert_eq!(timing.listing.last(), Some(&Duration::from_secs(120)));
    assert_eq!(timing.partial.last(), Some(&Duration::from_secs(1_800)));
}

struct Gate {
    entered: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
}

fn gated(
    orch: &Orchestrator,
    answer: impl Fn(usize) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) + Send + Sync + 'static,
) -> (Gate, Arc<AtomicUsize>) {
    let (enter, entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let released = Mutex::new(released);
    let enter = Mutex::new(enter);
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = runs.clone();
    orch.catalog_discovery.stub_for_test(move |_, _| {
        let run = counted.fetch_add(1, Ordering::SeqCst);
        if run == 0 {
            enter.lock().unwrap().send(()).unwrap();
            let _ = released.lock().unwrap().recv();
        }
        answer(run)
    });
    (Gate { entered, release }, runs)
}

#[tokio::test(flavor = "multi_thread")]
async fn refreshes_that_overlap_a_run_share_the_next_one_and_leave_one_timer() {
    let orch = orchestrator().await;
    enable(&orch, &[STUBBED]);
    orch.catalog_discovery
        .set_timing_for_test(timing(&[Duration::from_millis(400), NEVER], &[NEVER]));
    let (gate, runs) = gated(&orch, |_| {
        (Vec::new(), Some(DiscoveryFailure::transient("down")))
    });
    let first = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { refresh(&orch, STUBBED).await }
    });
    let gate = tokio::task::spawn_blocking(move || {
        gate.entered.recv().unwrap();
        gate
    })
    .await
    .unwrap();
    let overlapping: Vec<_> = (0..5)
        .map(|_| {
            let orch = orch.clone();
            cairn_common::task::spawn(async move { refresh(&orch, STUBBED).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(200)).await;
    gate.release.send(()).unwrap();
    first.await.unwrap();
    for waiter in overlapping {
        waiter.await.unwrap();
    }
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        2,
        "the first failure's timer was replaced by the second's longer one"
    );
    assert!(retrying(&orch, STUBBED));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_removed_during_a_run_stays_removed() {
    let orch = orchestrator().await;
    enable(&orch, &[STUBBED]);
    let (gate, runs) = gated(&orch, |_| {
        (
            vec![model("late")],
            Some(DiscoveryFailure::transient("partly down")),
        )
    });
    let running = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { refresh(&orch, STUBBED).await }
    });
    let gate = tokio::task::spawn_blocking(move || {
        gate.entered.recv().unwrap();
        gate
    })
    .await
    .unwrap();
    orch.update_settings(UpdateSettings {
        enabled_providers: Some(vec!["claude".into()]),
        ..Default::default()
    })
    .unwrap();
    gate.release.send(()).unwrap();
    running.await.unwrap();
    tokio::time::sleep(SOON * 5).await;
    assert_eq!(entry(&orch, STUBBED), None);
    assert_eq!(orch.catalog_discovery.activity(STUBBED), None);
    let _ = runs;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_removed_while_refreshes_wait_is_not_discovered_for_them() {
    const BEFORE: &str = "claude";
    let orch = orchestrator().await;
    enable(&orch, &[BEFORE, STUBBED]);
    let (enter, entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let (enter, released) = (Mutex::new(enter), Mutex::new(released));
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    orch.catalog_discovery.stub_for_test(move |provider, _| {
        if provider == BEFORE || provider == STUBBED {
            seen.lock().unwrap().push(provider.to_string());
            enter.lock().unwrap().send(()).unwrap();
            let _ = released.lock().unwrap().recv();
        }
        (vec![model("late")], None)
    });
    let single = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { refresh(&orch, STUBBED).await }
    });
    let entered = tokio::task::spawn_blocking(move || {
        entered.recv().unwrap();
        entered
    })
    .await
    .unwrap();
    let waiting = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { refresh(&orch, STUBBED).await }
    });
    let full = cairn_common::task::spawn({
        let orch = orch.clone();
        async move {
            tokio::task::spawn_blocking(move || orch.refresh_model_catalog())
                .await
                .unwrap()
        }
    });
    tokio::task::spawn_blocking(move || entered.recv().unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    orch.update_settings(UpdateSettings {
        enabled_providers: Some(vec![BEFORE.into()]),
        ..Default::default()
    })
    .unwrap();
    drop(release);
    single.await.unwrap();
    waiting.await.unwrap();
    full.await.unwrap();
    assert_eq!(entry(&orch, STUBBED), None);
    assert_eq!(orch.catalog_discovery.activity(STUBBED), None);
    assert_eq!(*asked.lock().unwrap(), [STUBBED, BEFORE]);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_an_accepted_discovery_publishes_what_it_staged() {
    let orch = orchestrator().await;
    enable(&orch, &[STUBBED]);
    let published = Arc::new(Mutex::new(Vec::new()));
    let (enter, entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let (enter, released) = (Mutex::new(enter), Mutex::new(released));
    let runs = AtomicUsize::new(0);
    let staged = published.clone();
    orch.catalog_discovery.stub_for_test(move |provider, _| {
        if provider != STUBBED {
            return (Vec::new(), None).into();
        }
        let run = runs.fetch_add(1, Ordering::SeqCst);
        if run == 0 {
            enter.lock().unwrap().send(()).unwrap();
            let _ = released.lock().unwrap().recv();
        }
        let staged = staged.clone();
        Discovered {
            once_accepted: Some(Box::new(move || staged.lock().unwrap().push(run))),
            ..(vec![model("found")], None).into()
        }
    });
    let running = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { refresh(&orch, STUBBED).await }
    });
    tokio::task::spawn_blocking(move || entered.recv().unwrap())
        .await
        .unwrap();
    orch.spawn_model_catalog_refresh();
    release.send(()).unwrap();
    running.await.unwrap();
    let published = published.lock().unwrap();
    assert!(
        !published.is_empty() && !published.contains(&0),
        "{published:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_that_arrives_while_a_result_is_being_written_waits_for_it() {
    for removal in [false, true] {
        let orch = orchestrator().await;
        enable(&orch, &["claude", STUBBED]);
        let order = Arc::new(Mutex::new(Vec::new()));
        let (enter, entered) = mpsc::channel();
        let enter = Mutex::new(enter);
        let runs = AtomicUsize::new(0);
        let written = order.clone();
        orch.catalog_discovery.stub_for_test(move |provider, _| {
            if provider != STUBBED || runs.fetch_add(1, Ordering::SeqCst) > 0 {
                return (Vec::new(), None).into();
            }
            let (enter, written) = (enter.lock().unwrap().clone(), written.clone());
            Discovered {
                once_accepted: Some(Box::new(move || {
                    enter.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(300));
                    written.lock().unwrap().push("written");
                })),
                ..(vec![model("found")], None).into()
            }
        });
        let running = cairn_common::task::spawn({
            let orch = orch.clone();
            async move { refresh(&orch, STUBBED).await }
        });
        let (changing, changed) = (orch.clone(), order.clone());
        tokio::task::spawn_blocking(move || {
            entered.recv().unwrap();
            if removal {
                changing
                    .update_settings(UpdateSettings {
                        enabled_providers: Some(vec!["claude".into()]),
                        ..Default::default()
                    })
                    .unwrap();
            } else {
                changing.spawn_model_catalog_refresh();
            }
            changed.lock().unwrap().push("changed");
        })
        .await
        .unwrap();
        running.await.unwrap();
        assert_eq!(*order.lock().unwrap(), ["written", "changed"]);
        if removal {
            assert_eq!(entry(&orch, STUBBED), None);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_provider_with_a_pending_retry_is_not_asked_again() {
    let orch = orchestrator().await;
    enable(&orch, &[STUBBED]);
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = runs.clone();
    orch.catalog_discovery.stub_for_test(move |provider, _| {
        if provider == STUBBED {
            counted.fetch_add(1, Ordering::SeqCst);
        }
        (Vec::new(), Some(DiscoveryFailure::transient("down")))
    });
    orch.catalog_discovery
        .set_timing_for_test(timing(&[Duration::from_millis(300)], &[NEVER]));
    refresh(&orch, STUBBED).await;
    orch.update_settings(UpdateSettings {
        enabled_providers: Some(vec!["claude".into()]),
        ..Default::default()
    })
    .unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(entry(&orch, STUBBED), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn credentials_changed_during_a_run_drop_its_result() {
    let orch = orchestrator().await;
    enable(&orch, &[STUBBED]);
    let (gate, _) = gated(&orch, |run| {
        (
            vec![model(if run == 0 { "old-key" } else { "new-key" })],
            None,
        )
    });
    let running = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { refresh(&orch, STUBBED).await }
    });
    let gate = tokio::task::spawn_blocking(move || {
        gate.entered.recv().unwrap();
        gate
    })
    .await
    .unwrap();
    orch.spawn_model_catalog_refresh();
    gate.release.send(()).unwrap();
    let answered = running.await.unwrap();
    assert_eq!(answered.models[0].id, "new-key");
    assert_eq!(ids(&orch, STUBBED), ["new-key"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_panics_or_overruns_leaves_later_refreshes_working() {
    for overruns in [false, true] {
        let orch = orchestrator().await;
        enable(&orch, &[STUBBED]);
        orch.catalog_discovery.set_timing_for_test(DiscoveryTiming {
            limit: Duration::from_millis(300),
            ..timing(&[NEVER], &[NEVER])
        });
        let runs = AtomicUsize::new(0);
        orch.catalog_discovery.stub_for_test(move |_, _| {
            if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                assert!(overruns, "a discovery that panics");
                std::thread::sleep(Duration::from_secs(1));
                return (vec![model("abandoned")], None);
            }
            (vec![model("found")], None)
        });
        let failed = refresh(&orch, STUBBED).await;
        assert!(failed.models.is_empty() && failed.error.is_some());
        assert!(retrying(&orch, STUBBED), "both can pass");
        assert_eq!(refresh(&orch, STUBBED).await.models[0].id, "found");
        if overruns {
            tokio::time::sleep(Duration::from_millis(1_200)).await;
            assert_eq!(ids(&orch, STUBBED), ["found"]);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn what_follows_a_retry_can_refresh_the_same_provider() {
    let listening: Arc<OnceLock<Orchestrator>> = Arc::default();
    let nested = Arc::new(AtomicUsize::new(0));
    let mut emitter = MockEventEmitter::new();
    let (heard, counted) = (listening.clone(), nested.clone());
    emitter.expect_emit().returning(move |event, payload| {
        if event == "config-changed" && payload["entity_type"] == "model_catalog" {
            if let Some(orch) = heard.get() {
                orch.refresh_provider_model_catalog_blocking(STUBBED);
                counted.fetch_add(1, Ordering::SeqCst);
            }
        }
        Ok(())
    });
    let orch = orchestrator_with(TestServicesBuilder::new().with_emitter(emitter)).await;
    let _ = listening.set(orch.clone());
    enable(&orch, &[STUBBED]);
    let runs = AtomicUsize::new(0);
    orch.catalog_discovery.stub_for_test(move |_, _| {
        if runs.fetch_add(1, Ordering::SeqCst) == 0 {
            return (Vec::new(), Some(DiscoveryFailure::transient("down")));
        }
        (vec![model("found")], None)
    });
    refresh(&orch, STUBBED).await;
    until("the nested refresh returns", || {
        nested.load(Ordering::SeqCst) > 0
    })
    .await;
    assert_eq!(ids(&orch, STUBBED), ["found"]);
}
