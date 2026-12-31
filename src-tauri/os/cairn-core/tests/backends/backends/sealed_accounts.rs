use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_core::credentials::{
    provider_slot, AccountHoldKind, AccountSecrets, AccountSource, ActualTargetKind, ApiProvider,
    CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAccount, ProviderAuth,
    RoutedProvider, SecretRef, API_KEY_FIELD,
};
use cairn_core::internal::backends::actual::models::{probe_targets_blocking, TargetState};
use cairn_core::internal::backends::{
    backend_for_name, Admitted, CompletionError, CompletionMessage, CompletionRequest,
    CompletionRole,
};
use cairn_core::internal::orchestrator::models::testing::bare_orchestrator;
use cairn_core::internal::orchestrator::models::ModelRuntime;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionReply, CompletionWire,
};
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::SelectedOffer;
use cairn_models::subscription::ModelHost;
use cairn_models::types::catalog::{
    claude_models, custom_key, ProviderModelCatalog, ServedVerb, VerbKind, Wire,
};
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageSnapshot, ProviderUsageWindow};
use cairn_secret_store::{Expected, SlotMeta, SlotValue, SECRET_STORE_FILE};
use zeroize::Zeroizing;

const UNMIGRATED: &str = "have not finished migration";

type Sent = (String, Vec<(String, String)>);

#[derive(Default)]
struct Recorder(Mutex<Vec<Sent>>);

impl Recorder {
    fn take(&self) -> Vec<Sent> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

impl Complete for Recorder {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        let CompletionWire::Chat(endpoint) = call.wire else {
            panic!("these providers complete over chat");
        };
        self.0
            .lock()
            .unwrap()
            .push((endpoint.chat_url.clone(), endpoint.headers.clone()));
        Ok(CompletionReply::Chat(
            serde_json::from_value(serde_json::json!({
                "choices": [{"message": {"role": "assistant", "content": "ok"}}]
            }))
            .unwrap(),
        ))
    }
}

struct Keyed {
    provider: ApiProvider,
    backend: String,
    model: &'static str,
    account_id: String,
    key: &'static str,
}

async fn workspace() -> (Orchestrator, Arc<Recorder>) {
    let mut orch = bare_orchestrator().await;
    let recorder = Arc::new(Recorder::default());
    let runtime = ModelRuntime {
        complete: recorder.clone(),
        ..orch.models_runtime().clone()
    };
    orch.set_models_runtime_for_test(runtime);
    let mut glm = claude_models().remove(0);
    glm.id = "glm-sealed".into();
    glm.model = "glm-sealed".into();
    glm.serves = Some(ServedVerb::conversation(Wire::OpenAiChatCompletions));
    orch.seed_model_catalog_for_test(ProviderModelCatalog {
        backend: "opencode-go".into(),
        models: vec![glm],
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });
    (orch, recorder)
}

fn hub(base_url: &str) -> ProviderAuth {
    ProviderAuth::custom_endpoint(
        base_url,
        CustomProtocol::OpenAiChatCompletions,
        Some("fixture-hub-key-5Tn8"),
        &[("x-tenant".into(), "fixture-hub-tenant-6Vp9".into())],
        CustomModelPolicy::Explicit {
            ids: vec!["hub-model".into()],
        },
        CustomSampling::default(),
        1_024,
    )
    .unwrap()
}

fn keyed_accounts(orch: &Orchestrator) -> Vec<Keyed> {
    let api_key = |key: &str| ProviderAuth::ApiKey { value: key.into() };
    let relay = ProviderAuth::actual_target(
        ActualTargetKind::Relay,
        "http://relay.invalid",
        Some("ac_fixture-relay-4Sm7"),
        Some("cluster-one"),
    )
    .unwrap();
    [
        (
            ApiProvider::OpenRouter,
            "openrouter",
            "openai/gpt-sealed",
            "fixture-openrouter-2Qk5",
            api_key("fixture-openrouter-2Qk5"),
        ),
        (
            ApiProvider::OpenCode,
            "opencode-go",
            "glm-sealed",
            "fixture-opencode-3Rl6",
            api_key("fixture-opencode-3Rl6"),
        ),
        (
            ApiProvider::Actual,
            "actual",
            "relay-model",
            "ac_fixture-relay-4Sm7",
            relay,
        ),
        (
            ApiProvider::Custom,
            "",
            "hub-model",
            "fixture-hub-key-5Tn8",
            hub("http://hub.invalid/v1"),
        ),
    ]
    .into_iter()
    .map(|(provider, backend, model, key, auth)| {
        let account_id = orch
            .add_account(provider, format!("{model} account"), auth, None)
            .unwrap()
            .id;
        let backend = match provider {
            ApiProvider::Custom => custom_key(&account_id),
            _ => backend.to_string(),
        };
        Keyed {
            provider,
            backend,
            model,
            account_id,
            key,
        }
    })
    .collect()
}

fn request(model: &str) -> CompletionRequest {
    CompletionRequest {
        system: None,
        messages: vec![CompletionMessage {
            role: CompletionRole::User,
            content: "hi".into(),
        }],
        model: model.into(),
        project_id: None,
        options: Default::default(),
        output_schema: None,
        timeout: Duration::from_secs(5),
        requirements: Default::default(),
        segments: Vec::new(),
        segment_codec: None,
        segment_frame: None,
    }
}

fn complete(orch: &Orchestrator, backend: &str, model: &str) -> Result<(), String> {
    backend_for_name(Some(backend))
        .complete(request(model), orch, Admitted::for_test(None))
        .map(|_| ())
        .map_err(|failure| {
            assert!(
                matches!(failure.error, CompletionError::Upstream(_)),
                "{backend} says why: {:?}",
                failure.error
            );
            failure.error.to_string()
        })
}

fn available(orch: &Orchestrator, backend: &str) -> Result<(), String> {
    backend_for_name(Some(backend)).response_completion_availability(orch, None)
}

fn header<'a>(sent: &'a Sent, name: &str) -> Option<&'a str> {
    sent.1
        .iter()
        .find(|(held, _)| held.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn slot(orch: &Orchestrator, account_id: &str) -> cairn_secret_store::Locator {
    let metadata = orch.provider_metadata().unwrap().unwrap();
    let account = metadata
        .accounts
        .iter()
        .find(|account| account.id == account_id)
        .unwrap();
    provider_slot::<SecretRef>(account).unwrap().0
}

fn secrets(orch: &Orchestrator) -> Arc<dyn AccountSecrets> {
    ModelHost::account_secrets(orch).unwrap()
}

fn held(orch: &Orchestrator, account: &Keyed) -> SlotMeta {
    secrets(orch)
        .lookup(&slot(orch, &account.account_id))
        .unwrap()
        .unwrap()
}

struct Unreadable {
    path: std::path::PathBuf,
    bytes: Vec<u8>,
}

impl Drop for Unreadable {
    fn drop(&mut self) {
        std::fs::write(&self.path, &self.bytes).unwrap();
    }
}

fn make_unreadable(orch: &Orchestrator) -> Unreadable {
    let path = orch
        .credential_store_handle()
        .config_dir()
        .join(SECRET_STORE_FILE);
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, "damaged").unwrap();
    Unreadable { path, bytes }
}

fn rotate(orch: &Orchestrator, account: &Keyed, value: SlotValue) {
    let held = held(orch, account);
    let rotated = secrets(orch)
        .put(
            account.provider.as_str(),
            held.locator,
            held.label,
            value,
            held.provenance,
        )
        .unwrap();
    assert_eq!(rotated.slot_ref, held.slot_ref);
}

fn unmigrate(orch: &Orchestrator) {
    std::fs::write(
        orch.credential_store_handle()
            .config_dir()
            .join("credentials.yaml"),
        "version: 2\n",
    )
    .unwrap();
}

fn jev() -> SelectedOffer {
    SelectedOffer {
        provider: "typesafe".into(),
        model: "jev-latest".into(),
        served: ServedVerb {
            verb: cairn_core::internal::backends::typesafe::declared_models()[0]
                .serves
                .clone()
                .unwrap()
                .remove(0)
                .verb,
            wire: Wire::SystemOne,
        },
    }
}

fn decision_headers(orch: &Orchestrator) -> Result<Vec<(String, String)>, String> {
    let (route, _) = backend_for_name(Some("typesafe"))
        .decision_route(orch, None, &jev(), &Admitted::for_test(None))
        .map_err(|error| error.to_string())?;
    let DecisionRoute::SystemOne { endpoint, .. } = route else {
        panic!("TypeSafe answers over System One");
    };
    Ok(endpoint.headers)
}

const CLAUDE_LOGIN: &str = "acc_sealed_claude";
const CODEX_LOGIN: &str = "acc_sealed_codex";

async fn signed_in() -> Orchestrator {
    let orch = bare_orchestrator().await;
    let login = |id: &str, api_provider, auth| ProviderAccount {
        id: id.into(),
        label: id.into(),
        api_provider,
        source: AccountSource::Configured,
        auth,
        project_id: None,
        sort_order: 0,
        created_at: 1,
        last_used_at: None,
        email: None,
        plan: Some("pro".into()),
        plan_choice: None,
        health: None,
    };
    let claude = serde_json::json!({"accessToken": "fixture-claude-login-8Xr2"}).to_string();
    let codex =
        serde_json::json!({"tokens": {"access_token": "fixture-codex-login-9Ys3"}}).to_string();
    orch.seed_provider_accounts(vec![
        login(
            CLAUDE_LOGIN,
            ApiProvider::Anthropic,
            ProviderAuth::ClaudeProfile {
                oauth: Some(claude),
            },
        ),
        login(
            CODEX_LOGIN,
            ApiProvider::OpenAI,
            ProviderAuth::OAuthToken { value: codex },
        ),
    ])
    .unwrap();
    orch
}

fn row(orch: &Orchestrator, id: &str) -> ProviderAccount<SecretRef> {
    let metadata = orch.provider_metadata().unwrap().unwrap();
    metadata
        .accounts
        .iter()
        .find(|account| account.id == id)
        .unwrap()
        .clone()
}

fn keeps_sealed_login(
    orch: &Orchestrator,
    id: &str,
    write: impl FnOnce(),
) -> ProviderAccount<SecretRef> {
    let path = orch
        .credential_store_handle()
        .config_dir()
        .join(SECRET_STORE_FILE);
    let sealed = || {
        let meta = secrets(orch).lookup(&slot(orch, id)).unwrap().unwrap();
        (meta, std::fs::read(&path).unwrap())
    };
    let (before, bytes) = sealed();
    write();
    let (after, written) = sealed();
    assert_eq!(after.slot_ref, before.slot_ref);
    assert_eq!(after.generation, before.generation);
    assert!(written == bytes, "the sealed file was rewritten");
    let account = row(orch, id);
    let named = match &account.auth {
        ProviderAuth::ClaudeProfile { oauth } => oauth.as_ref(),
        ProviderAuth::OAuthToken { value } => Some(value),
        other => panic!("not a subscription login: {other:?}"),
    };
    assert_eq!(named, Some(&before.slot_ref));
    account
}

fn window(remaining_percent: f64) -> ProviderUsageWindow {
    ProviderUsageWindow {
        id: "weekly".into(),
        label: "Week".into(),
        scope: ProviderUsageScope::Weekly,
        scope_target: None,
        used_percent: 100.0 - remaining_percent,
        remaining_percent,
        resets_at: Some(i64::MAX),
        reset_at_text: None,
        window_duration_mins: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn recording_usage_leaves_the_sealed_login_untouched() {
    let orch = signed_in().await;
    let snapshot = |backend: &str| ProviderUsageSnapshot {
        backend: backend.into(),
        captured_at: 100,
        windows: vec![window(60.0)],
        ..Default::default()
    };

    let claude = keeps_sealed_login(&orch, CLAUDE_LOGIN, || {
        let provider = RoutedProvider::Claude;
        let generation = orch
            .subscriptions()
            .credential_generation(&orch, provider, CLAUDE_LOGIN);
        assert!(orch
            .apply_captured_account_usage_if_current(
                provider,
                CLAUDE_LOGIN,
                generation,
                snapshot("claude"),
            )
            .unwrap());
    });
    let codex = keeps_sealed_login(&orch, CODEX_LOGIN, || {
        orch.record_codex_account_usage(CODEX_LOGIN, snapshot("codex"))
            .unwrap();
    });
    for account in [claude, codex] {
        let health = account.health.unwrap();
        assert_eq!(health.windows, [window(60.0)]);
        assert_eq!(health.windows_captured_at, Some(100));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn recording_health_leaves_the_sealed_login_untouched() {
    let orch = signed_in().await;
    for id in [CLAUDE_LOGIN, CODEX_LOGIN] {
        let measured = keeps_sealed_login(&orch, id, || {
            orch.record_account_health(id, vec![window(25.0)], None)
                .unwrap();
        });
        assert_eq!(measured.health.unwrap().windows, [window(25.0)]);

        let held = keeps_sealed_login(&orch, id, || {
            orch.record_account_hold(id, AccountHoldKind::Credits, "spent".into())
                .unwrap();
        });
        assert_eq!(
            held.health.unwrap().held.unwrap().kind,
            AccountHoldKind::Credits
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn recording_a_plan_leaves_the_sealed_login_untouched() {
    let orch = signed_in().await;
    let detected = keeps_sealed_login(&orch, CLAUDE_LOGIN, || {
        orch.update_account_metadata(CLAUDE_LOGIN, None, Some("max".into()))
            .unwrap();
    });
    assert_eq!(detected.plan.as_deref(), Some("max"));

    let chosen = keeps_sealed_login(&orch, CLAUDE_LOGIN, || {
        orch.set_account_plan(CLAUDE_LOGIN, Some("max_20x".into()))
            .unwrap();
    });
    assert_eq!(chosen.plan_choice.as_deref(), Some("max_20x"));
}

#[tokio::test(flavor = "multi_thread")]
async fn each_request_carries_the_key_its_slot_holds_at_that_moment() {
    let (orch, recorder) = workspace().await;
    for account in keyed_accounts(&orch) {
        available(&orch, &account.backend).unwrap();
        complete(&orch, &account.backend, account.model).unwrap();
        let sent = recorder.take().remove(0);
        assert_eq!(
            header(&sent, "authorization"),
            Some(format!("Bearer {}", account.key).as_str()),
            "{}",
            account.backend
        );
        if account.provider == ApiProvider::Custom {
            assert_eq!(header(&sent, "x-tenant"), Some("fixture-hub-tenant-6Vp9"));
        }
        if account.provider == ApiProvider::Actual {
            assert_eq!(header(&sent, "x-cluster-id"), Some("cluster-one"));
        }

        let replaced = format!("{}-replaced", account.key);
        rotate(
            &orch,
            &account,
            SlotValue::single(API_KEY_FIELD, Zeroizing::new(replaced.clone())).with(
                "header:x-tenant",
                Zeroizing::new("fixture-tenant-replaced".into()),
            ),
        );
        complete(&orch, &account.backend, account.model).unwrap();
        let sent = recorder.take().remove(0);
        assert_eq!(
            header(&sent, "authorization"),
            Some(format!("Bearer {replaced}").as_str()),
            "{} kept an earlier key",
            account.backend
        );
        if account.provider == ApiProvider::Custom {
            assert_eq!(header(&sent, "x-tenant"), Some("fixture-tenant-replaced"));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn replacing_custom_endpoint_settings_preserves_omitted_credentials() {
    let (orch, recorder) = workspace().await;
    let id = orch
        .add_account(
            ApiProvider::Custom,
            "Hub".into(),
            hub("http://first.invalid/v1"),
            None,
        )
        .unwrap()
        .id;
    let inherited = orch.custom_provider_inherited_fields(&id).unwrap();
    let updated = ProviderAuth::custom_endpoint(
        "http://second.invalid/v1",
        CustomProtocol::OpenAiChatCompletions,
        None,
        &[],
        CustomModelPolicy::Explicit {
            ids: vec!["hub-model".into()],
        },
        CustomSampling::default(),
        1_024,
    )
    .unwrap();
    orch.update_custom_provider(&id, None, Some(updated), inherited.version, true, true)
        .unwrap();

    complete(&orch, &custom_key(&id), "hub-model").unwrap();
    let sent = recorder.take().remove(0);
    assert_eq!(
        header(&sent, "authorization"),
        Some("Bearer fixture-hub-key-5Tn8")
    );
    assert_eq!(header(&sent, "x-tenant"), Some("fixture-hub-tenant-6Vp9"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_during_an_edit_never_sends_one_endpoints_key_to_another() {
    let (orch, recorder) = workspace().await;
    let endpoint = |name: &str| {
        ProviderAuth::custom_endpoint(
            &format!("http://{name}.invalid/v1"),
            CustomProtocol::OpenAiChatCompletions,
            Some(&format!("fixture-key-for-{name}")),
            &[],
            CustomModelPolicy::Discover,
            CustomSampling::default(),
            1_024,
        )
        .unwrap()
    };
    let id = orch
        .add_account(ApiProvider::Custom, "Hub".into(), endpoint("first"), None)
        .unwrap()
        .id;
    let backend = custom_key(&id);
    let editor = {
        let (orch, id) = (orch.clone(), id.clone());
        let edits: Vec<_> = (0..20)
            .map(|round| endpoint(if round % 2 == 0 { "second" } else { "first" }))
            .collect();
        std::thread::spawn(move || {
            for auth in edits {
                let held = orch.custom_provider_inherited_fields(&id).unwrap();
                orch.update_custom_provider(&id, None, Some(auth), held.version, false, false)
                    .unwrap();
            }
        })
    };
    while !editor.is_finished() {
        complete(&orch, &backend, "any").unwrap();
    }
    editor.join().unwrap();
    complete(&orch, &backend, "any").unwrap();
    let sent = recorder.take();
    assert_eq!(
        sent.last().unwrap().0,
        "http://first.invalid/v1/chat/completions"
    );
    for request in &sent {
        let name = request
            .0
            .strip_prefix("http://")
            .and_then(|url| url.split_once('.'))
            .unwrap()
            .0;
        assert_eq!(
            header(request, "authorization"),
            Some(format!("Bearer fixture-key-for-{name}").as_str())
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_locked_store_refuses_the_request_and_never_says_the_account_is_missing() {
    let (orch, recorder) = workspace().await;
    let accounts = keyed_accounts(&orch);
    orch.add_account(
        ApiProvider::TypeSafe,
        "TypeSafe".into(),
        ProviderAuth::ApiKey {
            value: "fixture-typesafe-7Wq1".into(),
        },
        None,
    )
    .unwrap();
    orch.add_account(
        ApiProvider::Ollama,
        "Studio".into(),
        ProviderAuth::base_url("http://studio.invalid:11434").unwrap(),
        None,
    )
    .unwrap();
    assert!(decision_headers(&orch).unwrap().contains(&(
        "authorization".into(),
        "Bearer fixture-typesafe-7Wq1".into()
    )));

    let broken = make_unreadable(&orch);
    for account in &accounts {
        available(&orch, &account.backend)
            .unwrap_or_else(|error| panic!("{} opened its slot: {error}", account.backend));
        let refused = complete(&orch, &account.backend, account.model).unwrap_err();
        for absent in ["needs an", "no longer configured", "No Actual target"] {
            assert!(!refused.contains(absent), "{}: {refused}", account.backend);
        }
        assert!(!refused.contains(account.key), "{refused}");
    }
    assert!(
        recorder.take().is_empty(),
        "nothing is sent without its key"
    );

    let refused = decision_headers(&orch).unwrap_err();
    assert!(!refused.contains("needs an API key"), "{refused}");
    let probed = probe_targets_blocking(&orch, None).unwrap();
    assert_eq!(probed.len(), 1);
    assert_eq!(probed[0].state, TargetState::CredentialUnavailable);
    assert!(probed[0].detail.is_some());
    cairn_core::internal::orchestrator::served_api::clients::remote_account(&orch).unwrap();
    complete(&orch, "ollama", "qwen3").unwrap();
    assert_eq!(
        recorder.take()[0].0,
        "http://studio.invalid:11434/v1/chat/completions"
    );

    drop(broken);
    for account in &accounts {
        complete(&orch, &account.backend, account.model).unwrap();
    }
    assert_eq!(recorder.take().len(), accounts.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_slot_refuses_one_account_and_sends_nothing() {
    let (orch, recorder) = workspace().await;
    for account in keyed_accounts(&orch) {
        let held = held(&orch, &account);
        assert!(secrets(&orch)
            .remove_if(&held.locator, &Expected::from(&held))
            .unwrap());
        available(&orch, &account.backend).unwrap();
        let refused = complete(&orch, &account.backend, account.model).unwrap_err();
        assert!(!refused.contains("needs an"), "{refused}");
        assert!(recorder.take().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn no_account_and_an_unmigrated_home_are_told_apart() {
    let (orch, recorder) = workspace().await;
    let custom = custom_key("acc_gone");
    let backends = [
        (
            "openrouter",
            "openai/gpt-sealed",
            "needs an OpenRouter API key",
        ),
        ("opencode-go", "glm-sealed", "needs an OpenCode Go API key"),
        ("actual", "relay-model", "Actual"),
        ("ollama", "qwen3", "Ollama host"),
        (custom.as_str(), "hub-model", "no longer configured"),
    ];
    let typesafe = backend_for_name(Some("typesafe"));
    for (backend, model, absent) in backends {
        for refused in [
            available(&orch, backend).unwrap_err(),
            complete(&orch, backend, model).unwrap_err(),
        ] {
            assert!(refused.contains(absent), "{backend}: {refused}");
        }
    }
    assert!(decision_headers(&orch)
        .unwrap_err()
        .contains("needs an API key"));
    assert!(typesafe.serves(&orch, None).is_empty());
    assert!(probe_targets_blocking(&orch, None).unwrap().is_empty());

    unmigrate(&orch);
    for (backend, model, _) in backends {
        for refused in [
            available(&orch, backend).unwrap_err(),
            complete(&orch, backend, model).unwrap_err(),
        ] {
            assert!(refused.contains(UNMIGRATED), "{backend}: {refused}");
        }
    }
    assert!(decision_headers(&orch).unwrap_err().contains(UNMIGRATED));
    assert_eq!(
        typesafe.serves(&orch, None)[0].verb.kind(),
        VerbKind::Decide
    );
    assert!(probe_targets_blocking(&orch, None)
        .unwrap_err()
        .contains(UNMIGRATED));
    assert!(
        cairn_core::internal::orchestrator::served_api::clients::remote_account(&orch)
            .unwrap_err()
            .contains(UNMIGRATED)
    );
    assert!(recorder.take().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_endpoint_without_a_key_works_while_the_store_is_locked() {
    let (orch, recorder) = workspace().await;
    let keyless = ProviderAuth::custom_endpoint(
        "http://127.0.0.1:1/v1",
        CustomProtocol::OpenAiChatCompletions,
        None,
        &[],
        CustomModelPolicy::Discover,
        CustomSampling::default(),
        1_024,
    )
    .unwrap();
    let id = orch
        .add_account(ApiProvider::Custom, "Local".into(), keyless, None)
        .unwrap()
        .id;
    orch.add_account(
        ApiProvider::Actual,
        "Studio".into(),
        ProviderAuth::actual_target(ActualTargetKind::Local, "http://127.0.0.1:1", None, None)
            .unwrap(),
        None,
    )
    .unwrap();
    // WHY: the store file exists only after a first write, and breaking it needs the file.
    let keyed = keyed_accounts(&orch);
    let _broken = make_unreadable(&orch);
    complete(&orch, &keyed[0].backend, keyed[0].model).unwrap_err();
    complete(&orch, &custom_key(&id), "any").unwrap();
    complete(&orch, "actual", "any").unwrap();
    for sent in recorder.take() {
        assert_eq!(header(&sent, "authorization"), None);
    }
}
