use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_models::types::catalog::{
    claude_models, custom_key, ProviderModelCatalog, ServedVerb, Wire,
};
use cairn_secret_store::custody::MemoryCustody;
use cairn_secret_store::{SealedFileStore, SecretBackend, StoreState};

use super::*;
use crate::backends::http_loop::scripted::ScriptedComplete;
use crate::backends::start_attempt::{StartAttempt, StartPhase};
use crate::backends::{backend_for_name, Admitted};
use crate::credentials::{ActualTargetKind, CustomModelPolicy, CustomProtocol, CustomSampling};
use crate::orchestrator::models::{testing, ModelRuntime};
use crate::orchestrator::OrchestratorBuilder;
use crate::security::broker::store::BrokerAccountSecrets;

const KEY: &str = "fixture-session-login-4Tz8";
const GLM: &str = "glm-session";
const OPENROUTER: (&str, &str) = ("openrouter", "OpenRouter");

struct Home {
    root: PathBuf,
    custody: Arc<MemoryCustody>,
}

impl Home {
    fn new() -> Self {
        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        std::fs::create_dir_all(root.join("config")).unwrap();
        Self {
            root,
            custody: Arc::new(MemoryCustody::new()),
        }
    }

    fn config_dir(&self) -> PathBuf {
        self.root.join("config")
    }

    fn store(&self) -> Arc<SealedFileStore> {
        Arc::new(SealedFileStore::open(
            self.config_dir(),
            self.custody.clone(),
            Duration::from_secs(10),
        ))
    }

    async fn open(&self) -> Orchestrator {
        orchestrator(&self.root.join("open"), self.config_dir(), self.store()).await
    }

    async fn closed(&self) -> Orchestrator {
        self.custody.set_unavailable(Some("the keychain is locked"));
        let store = self.store();
        assert_ne!(store.state(), StoreState::Ready);
        self.custody.set_unavailable(None);
        orchestrator(&self.root.join("closed"), self.config_dir(), store).await
    }
}

async fn orchestrator(
    data: &Path,
    config_dir: PathBuf,
    store: Arc<SealedFileStore>,
) -> Orchestrator {
    std::fs::create_dir_all(data).unwrap();
    let db = LocalDb::open_migrated_for_test(data.join("orch.db"))
        .await
        .unwrap();
    let search = SearchIndex::open_or_create(data.join("search")).unwrap();
    let mut orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), Arc::new(search))),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir,
        crate::surface_testing::surface_ports(),
    )
    .provider_secrets(Arc::new(BrokerAccountSecrets::over(store)))
    .build();
    orch.catalog_discovery
        .stub_for_test(|_, _| (Vec::new(), None));
    let runtime = ModelRuntime {
        complete: Arc::new(ScriptedComplete::new(Vec::new()).0),
        ..orch.models_runtime().clone()
    };
    orch.set_models_runtime_for_test(runtime);
    let mut glm = claude_models().remove(0);
    glm.id = GLM.into();
    glm.model = GLM.into();
    glm.supported_parameters = vec!["tools".into()];
    glm.serves = Some(ServedVerb::conversation(Wire::OpenAiChatCompletions));
    orch.seed_model_catalog_for_test(ProviderModelCatalog {
        backend: "opencode-go".into(),
        models: vec![glm],
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });
    orch
}

fn add(orch: &Orchestrator, provider: ApiProvider, auth: ProviderAuth) -> String {
    orch.add_account(provider, "Session login".into(), auth, None)
        .unwrap()
        .id
}

fn api_key(key: &str) -> ProviderAuth {
    ProviderAuth::ApiKey { value: key.into() }
}

fn custom(key: Option<&str>) -> ProviderAuth {
    ProviderAuth::custom_endpoint(
        "http://127.0.0.1:1/v1",
        CustomProtocol::OpenAiChatCompletions,
        key,
        &[],
        CustomModelPolicy::Discover,
        CustomSampling::default(),
        1_024,
    )
    .unwrap()
}

fn actual(key: Option<&str>) -> ProviderAuth {
    let kind = match key {
        Some(_) => ActualTargetKind::Relay,
        None => ActualTargetKind::Local,
    };
    ProviderAuth::actual_target(kind, "http://127.0.0.1:1", key, key.map(|_| "cluster")).unwrap()
}

struct Route {
    backend: String,
    model: &'static str,
    account_id: String,
}

fn sealed_routes(orch: &Orchestrator) -> Vec<Route> {
    let openrouter = add(orch, ApiProvider::OpenRouter, api_key(KEY));
    let opencode = add(orch, ApiProvider::OpenCode, api_key(KEY));
    let actual = add(
        orch,
        ApiProvider::Actual,
        actual(Some(&format!("ac_{KEY}"))),
    );
    let custom = add(orch, ApiProvider::Custom, custom(Some(KEY)));
    [
        ("openrouter".to_string(), "openai/gpt-session", openrouter),
        ("opencode-go".to_string(), GLM, opencode),
        ("actual".to_string(), "relay-model", actual),
        (custom_key(&custom), "hub-model", custom),
    ]
    .into_iter()
    .map(|(backend, model, account_id)| Route {
        backend,
        model,
        account_id,
    })
    .collect()
}

async fn start(
    orch: &Orchestrator,
    route: &Route,
    access: CredentialAccess,
) -> (Result<(), String>, StartAttempt) {
    start_on(orch, route, access, None).await
}

async fn start_on(
    orch: &Orchestrator,
    route: &Route,
    access: CredentialAccess,
    login_account: Option<&str>,
) -> (Result<(), String>, StartAttempt) {
    let run_id = format!("run-{}", route.account_id);
    let mut config = testing::config(&run_id, "session-login", route.model, false);
    config.credential_access = access;
    config.login_account = login_account.map(str::to_string);
    orch.start_attempts.open(&run_id);
    let (starting, backend) = (orch.clone(), route.backend.clone());
    let result = tokio::task::spawn_blocking(move || {
        backend_for_name(Some(&backend)).start_session(config, &starting, Admitted::for_test(None))
    })
    .await
    .unwrap();
    (result, orch.start_attempts.take(&run_id).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_automatic_start_waits_on_its_account_without_asking_for_the_key() {
    let home = Home::new();
    let routes = sealed_routes(&home.open().await);
    let orch = home.closed().await;
    let asked = home.custody.loads();

    for route in &routes {
        let (result, attempt) = start(&orch, route, CredentialAccess::NoPrompt).await;
        let refused = result.unwrap_err();
        assert!(!refused.contains(KEY), "{}: {refused}", route.backend);
        assert!(attempt.login_unavailable, "{}: {refused}", route.backend);
        assert_eq!(
            attempt.unavailable_account.as_deref(),
            Some(route.account_id.as_str()),
            "{}",
            route.backend
        );
        assert_eq!(attempt.phase, StartPhase::Preparing);
    }
    assert_eq!(home.custody.loads(), asked, "nobody was asked for the key");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_configured_key_with_a_missing_slot_waits_on_the_same_account() {
    let home = Home::new();
    let orch = home.open().await;
    let routes = sealed_routes(&orch);
    let broker = orch.provider_secret_backend().unwrap();
    let asked = home.custody.loads();

    for route in routes.iter().take(2) {
        let locator = crate::credentials::provider_locator(&route.account_id).unwrap();
        let slot = broker.lookup(&locator).unwrap().unwrap();
        assert!(broker
            .remove_if(&locator, &cairn_secret_store::Expected::from(&slot))
            .unwrap());

        let (result, attempt) = start(&orch, route, CredentialAccess::NoPrompt).await;
        assert!(result.is_err(), "{}", route.backend);
        assert!(attempt.login_unavailable, "{}", route.backend);
        assert_eq!(
            attempt.unavailable_account.as_deref(),
            Some(route.account_id.as_str())
        );
        assert_eq!(attempt.phase, StartPhase::Preparing);
    }
    assert_eq!(home.custody.loads(), asked);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_persons_start_may_ask_for_the_key() {
    for index in 0..4 {
        let home = Home::new();
        let route = sealed_routes(&home.open().await).remove(index);
        let orch = home.closed().await;
        let asked = home.custody.loads();

        let (result, attempt) = start(&orch, &route, CredentialAccess::PromptAllowed).await;
        assert!(!attempt.login_unavailable, "{}: {result:?}", route.backend);
        assert_eq!(home.custody.loads(), asked + 1, "{}", route.backend);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_automatic_start_without_a_sealed_login_ignores_a_closed_store() {
    let home = Home::new();
    let open = home.open().await;
    // WHY: the store has no key to be locked out of until something is sealed in it.
    add(&open, ApiProvider::TypeSafe, api_key(KEY));
    let hub = add(&open, ApiProvider::Custom, custom(None));
    let local = add(&open, ApiProvider::Actual, actual(None));
    let orch = home.closed().await;
    let asked = home.custody.loads();

    for (backend, account_id) in [(custom_key(&hub), hub), ("actual".to_string(), local)] {
        let route = Route {
            backend,
            model: "local-model",
            account_id,
        };
        let (result, attempt) = start(&orch, &route, CredentialAccess::NoPrompt).await;
        assert!(!attempt.login_unavailable, "{}: {result:?}", route.backend);
    }
    assert_eq!(home.custody.loads(), asked);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_told_its_account_never_moves_to_another() {
    let home = Home::new();
    let open = home.open().await;
    let preferred = sealed_routes(&open);
    let waited_for = sealed_routes(&open);
    let orch = home.closed().await;
    let asked = home.custody.loads();

    for (route, other) in preferred.iter().zip(&waited_for).take(3) {
        for (login_account, expected) in [
            (None, &route.account_id),
            (Some(other.account_id.as_str()), &other.account_id),
        ] {
            let (_, attempt) =
                start_on(&orch, route, CredentialAccess::NoPrompt, login_account).await;
            assert_eq!(
                attempt.unavailable_account.as_ref(),
                Some(expected),
                "{}",
                route.backend
            );
        }
        let (result, attempt) = start_on(
            &orch,
            route,
            CredentialAccess::NoPrompt,
            Some("acc_removed"),
        )
        .await;
        let refused = result.unwrap_err();
        assert!(refused.contains("no longer configured"), "{refused}");
        assert!(!attempt.login_unavailable, "{}", route.backend);
    }
    assert_eq!(home.custody.loads(), asked);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_account_is_the_only_one_used() {
    let home = Home::new();
    let open = home.open().await;
    let preferred = add(
        &open,
        ApiProvider::OpenRouter,
        api_key("fixture-preferred-1Qa"),
    );
    let waited_for = add(
        &open,
        ApiProvider::OpenRouter,
        api_key("fixture-waited-for-2Wb"),
    );
    let read = |orch: &Orchestrator, account_id: Option<&str>| {
        session_api_key(
            orch,
            ApiProvider::OpenRouter,
            OPENROUTER,
            SessionLogin {
                access: CredentialAccess::NoPrompt,
                account_id,
            },
        )
    };

    let chosen = read(&open, None).unwrap().unwrap();
    assert_eq!(chosen.expose(), "fixture-preferred-1Qa");
    let named = read(&open, Some(&waited_for)).unwrap().unwrap();
    assert_eq!(named.expose(), "fixture-waited-for-2Wb");

    let closed = home.closed().await;
    for (asked_for, refused) in [(None, &preferred), (Some(waited_for.as_str()), &waited_for)] {
        let refusal = read(&closed, asked_for).map(|_| ()).unwrap_err();
        assert!(matches!(refusal.error, LoginError::Unavailable(_)));
        assert_eq!(refusal.account_id.as_ref(), Some(refused));
    }

    let removed = read(&open, Some("acc_removed")).map(|_| ()).unwrap_err();
    assert!(
        matches!(&removed.error, LoginError::Other(reason) if reason.contains("no longer configured")),
        "{removed:?}"
    );
}
