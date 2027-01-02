use cairn_core::credentials::store;
use cairn_core::credentials::{AccountOverrides, ApiProvider, ProviderAuth, RoutedProvider};
use cairn_core::credentials::{ProviderAccount, SecretRef};
use cairn_core::internal::orchestrator::identity::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_models::subscription::testing::TempHomes;
use cairn_models::subscription::{ModelHost, Unsubscribed};
use std::sync::Arc;

mod accounts;

async fn test_orchestrator() -> Orchestrator {
    test_builder().await.build()
}

#[tokio::test]
async fn git_signing_draft_refuses_without_persisting_input() {
    use cairn_core::internal::orchestrator::owned_workspace_settings::{
        apply_git, git_snapshot, preview_git,
    };
    let orch = test_orchestrator().await;
    let (_, baseline) = git_snapshot(&orch).unwrap();
    let value = serde_json::json!({"update": [{"id": "unused", "signingKeyRef": "sentinel"}]});
    let error = preview_git(&orch, &value, Some(&baseline)).err().unwrap();
    assert_eq!(
        error,
        "Git identities carry no signing key; signing isn't configurable here."
    );
    assert!(!error.contains("sentinel"));
    assert_eq!(
        apply_git(&orch, &value, &baseline, serde_json::Value::Null).unwrap_err(),
        error
    );
    assert_eq!(git_snapshot(&orch).unwrap().1, baseline);
    assert!(!orch.config_dir.join("credentials.yaml").exists());
}

async fn test_builder() -> OrchestratorBuilder {
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let db = LocalDb::open(root.join("orch.db")).await.unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(
        db_state,
        services,
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .provider_test_custody()
    .subscriptions(Arc::new(TempHomes::new(config_dir.join("claude-profiles"))))
}

#[derive(Default)]
struct Generations(
    std::sync::Mutex<Option<String>>,
    std::sync::atomic::AtomicUsize,
);

impl Generations {
    fn set(&self, generation: &str) {
        *self.0.lock().unwrap() = Some(generation.to_string());
    }
}

impl cairn_models::subscription::Subscriptions for Generations {
    fn claude_home(&self, host: &dyn ModelHost, id: &str) -> Option<std::path::PathBuf> {
        Unsubscribed.claude_home(host, id)
    }
    fn prepare_claude_home(
        &self,
        host: &dyn ModelHost,
        id: &str,
    ) -> Result<std::path::PathBuf, String> {
        Unsubscribed.prepare_claude_home(host, id)
    }
    fn claude_home_signed_in(&self, host: &dyn ModelHost, id: &str) -> bool {
        Unsubscribed.claude_home_signed_in(host, id)
    }
    fn release_claude_home(&self, host: &dyn ModelHost, id: &str) -> Result<(), String> {
        Unsubscribed.release_claude_home(host, id)
    }
    fn claude_session_credential(
        &self,
        host: &dyn ModelHost,
        id: &str,
        access: cairn_core::credentials::CredentialAccess,
    ) -> Result<
        cairn_models::subscription::ClaudeSessionCredential,
        cairn_core::credentials::LoginError,
    > {
        Unsubscribed.claude_session_credential(host, id, access)
    }
    fn current_claude_credential(
        &self,
        host: &dyn ModelHost,
        id: &str,
        access: cairn_core::credentials::CredentialAccess,
    ) -> Result<
        Option<cairn_models::subscription::ClaudeSessionCredential>,
        cairn_core::credentials::LoginError,
    > {
        Unsubscribed.current_claude_credential(host, id, access)
    }
    fn current_codex_login(
        &self,
        host: &dyn ModelHost,
        id: &str,
        access: cairn_core::credentials::CredentialAccess,
    ) -> Result<cairn_models::codex::tokens::CodexSessionLogin, cairn_core::credentials::LoginError>
    {
        Unsubscribed.current_codex_login(host, id, access)
    }
    fn renew_claude_credentials(
        &self,
        host: &dyn ModelHost,
        access: cairn_core::credentials::CredentialAccess,
    ) -> Vec<String> {
        Unsubscribed.renew_claude_credentials(host, access)
    }
    fn renew_codex_credentials(
        &self,
        host: &dyn ModelHost,
        access: cairn_core::credentials::CredentialAccess,
    ) -> Vec<String> {
        Unsubscribed.renew_codex_credentials(host, access)
    }
    fn claude_credential_rejected(
        &self,
        host: &dyn ModelHost,
        id: &str,
        generation: u64,
    ) -> Result<cairn_models::subscription::ClaudeSessionCredential, String> {
        Unsubscribed.claude_credential_rejected(host, id, generation)
    }
    fn migrate_claude_homes(&self, host: &dyn ModelHost) -> Vec<String> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Unsubscribed.migrate_claude_homes(host)
    }
    fn codex_session_login(
        &self,
        host: &dyn ModelHost,
        auth: &cairn_models::codex::tokens::CodexAuthState,
    ) -> Result<cairn_models::interface::session::Secret<serde_json::Value>, String> {
        Unsubscribed.codex_session_login(host, auth)
    }
    fn probe_usage(
        &self,
        host: &dyn ModelHost,
        provider: RoutedProvider,
        id: Option<&str>,
        access: cairn_core::credentials::CredentialAccess,
    ) -> (
        cairn_models::types::usage::ProviderUsageSnapshot,
        Option<String>,
    ) {
        Unsubscribed.probe_usage(host, provider, id, access)
    }
    fn credential_generation(
        &self,
        _host: &dyn ModelHost,
        _provider: RoutedProvider,
        _id: &str,
    ) -> Option<String> {
        self.0.lock().unwrap().clone()
    }
    fn consume_usage_reset(
        &self,
        host: &dyn ModelHost,
        provider: RoutedProvider,
        id: &str,
    ) -> Result<cairn_models::types::usage::ProviderUsageResetResult, String> {
        Unsubscribed.consume_usage_reset(host, provider, id)
    }
    fn refresh_codex(
        &self,
        host: &dyn ModelHost,
        request: cairn_models::codex::tokens::CodexRefreshRequest,
        access: cairn_models::accounts::CredentialAccess,
    ) -> Result<
        cairn_models::codex::tokens::CodexSessionLogin,
        cairn_models::codex::tokens::CodexRefreshFailure,
    > {
        Unsubscribed.refresh_codex(host, request, access)
    }

    fn start_sign_in(
        &self,
        host: std::sync::Arc<dyn ModelHost>,
        request: cairn_models::subscription::SignInRequest,
    ) -> cairn_models::subscription::SignInFuture<
        Result<cairn_models::subscription::SignInStart, cairn_models::subscription::SignInError>,
    > {
        Unsubscribed.start_sign_in(host, request)
    }
    fn sign_in_status(
        &self,
        sign_in_ref: &str,
    ) -> Result<cairn_models::subscription::SignInStatus, cairn_models::subscription::SignInError>
    {
        Unsubscribed.sign_in_status(sign_in_ref)
    }
    fn submit_sign_in_code(
        &self,
        host: std::sync::Arc<dyn ModelHost>,
        sign_in_ref: String,
        code: String,
    ) -> cairn_models::subscription::SignInFuture<
        Result<
            cairn_models::subscription::SubmitCodeResult,
            cairn_models::subscription::SignInError,
        >,
    > {
        Unsubscribed.submit_sign_in_code(host, sign_in_ref, code)
    }
    fn cancel_sign_in(&self, host: &dyn ModelHost, sign_in_ref: &str) -> bool {
        Unsubscribed.cancel_sign_in(host, sign_in_ref)
    }
    fn pending_sign_ins(&self) -> Vec<cairn_models::subscription::PendingSignIn> {
        Unsubscribed.pending_sign_ins()
    }
}

async fn test_orchestrator_with(
    subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let db = LocalDb::open(root.join("orch.db")).await.unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .subscriptions(subscriptions)
    .build()
}

#[tokio::test(flavor = "multi_thread")]
async fn without_subscription_support_a_managed_claude_session_is_refused() {
    let orch = test_orchestrator_with(Arc::new(Unsubscribed)).await;
    let account = orch
        .add_account(
            ApiProvider::Anthropic,
            "Claude".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    let identity = orch
        .resolve_provider_account("claude", &account.id)
        .expect("the managed account resolves");
    assert!(matches!(
        identity.claude_auth,
        Some(cairn_core::credentials::ClaudeAuth::ManagedProfile { ref account_id }) if account_id == &account.id
    ));
    cairn_core::internal::backends::claude::claude_launch_credential(
        &orch,
        &identity,
        cairn_core::credentials::CredentialAccess::PromptAllowed,
    )
    .expect_err("no subscription support, no managed launch");
}

fn usage_window(
    id: &str,
    target: Option<&str>,
    remaining_percent: f64,
) -> cairn_models::types::usage::ProviderUsageWindow {
    cairn_models::types::usage::ProviderUsageWindow {
        id: id.to_string(),
        label: id.to_string(),
        scope: cairn_models::types::usage::ProviderUsageScope::Weekly,
        scope_target: target.map(str::to_string),
        used_percent: 100.0 - remaining_percent,
        remaining_percent,
        resets_at: Some(i64::MAX),
        reset_at_text: None,
        window_duration_mins: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_codex_sign_in_that_ends_after_the_pause_stores_nothing() {
    use cairn_common::installation_move::{
        write_record, MovePhase, MoveRecord, Reservation, RECORD_VERSION,
    };
    use cairn_models::subscription::SignInTarget;

    let orch = test_orchestrator().await;
    let sign_in = |account: &str, target: &SignInTarget| {
        orch.record_codex_sign_in(
            codex_auth_json(account, "one@example.com", "refresh-one"),
            None,
            target,
        )
    };
    let held = sign_in("acct-one", &SignInTarget::New).unwrap();
    let listed = orch.config_dir.join("provider-accounts.yaml");
    let before = std::fs::read(&listed).unwrap();
    let quiet = MoveRecord {
        return_trip: None,
        version: RECORD_VERSION,
        destination: None,
        move_id: "move-1".into(),
        since_ms: 1,
        state: MovePhase::Quiet {
            reservation: Reservation::Owed,
            build_id: None,
            export: None,
            choices: Default::default(),
        },
    };
    write_record(&orch.config_dir, &quiet).unwrap();
    for (account, target) in [
        ("acct-two", SignInTarget::New),
        ("acct-one", SignInTarget::Account(held.id)),
    ] {
        let refused = sign_in(account, &target).unwrap_err();
        assert!(
            refused.message.contains("moves to another machine"),
            "{}",
            refused.message
        );
        assert_eq!(std::fs::read(&listed).unwrap(), before);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn adding_accounts_preserves_each_persisted_profile() {
    let orch = test_orchestrator().await;
    let first = orch
        .add_account(
            ApiProvider::Anthropic,
            "First".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    let second = orch
        .add_account(
            ApiProvider::Anthropic,
            "Second".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();

    orch.record_account_health(&first.id, vec![usage_window("weekly", None, 50.0)], None)
        .expect("the first account remains stored");
    let persisted = store::read_provider_metadata(&orch.config_dir)
        .unwrap()
        .expect("provider metadata persisted");
    assert!(persisted
        .accounts
        .iter()
        .any(|account| account.id == first.id));
    assert!(persisted
        .accounts
        .iter()
        .any(|account| account.id == second.id));
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_exhausted_claude_profile_keeps_healthy_profile_routable_after_restart() {
    let orch = test_orchestrator().await;
    let exhausted = orch
        .add_account(
            ApiProvider::Anthropic,
            "Exhausted".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    let healthy = orch
        .add_account(
            ApiProvider::Anthropic,
            "Healthy".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    orch.record_account_health(&exhausted.id, vec![usage_window("weekly", None, 0.0)], None)
        .unwrap();
    orch.record_account_health(
        &healthy.id,
        vec![
            usage_window("weekly", None, 99.0),
            usage_window("fable", Some("Fable"), 0.0),
        ],
        None,
    )
    .unwrap();
    orch.set_project_overrides(
        "project",
        Some(AccountOverrides {
            anthropic_account_id: Some(exhausted.id.clone()),
            ..Default::default()
        }),
    )
    .unwrap();

    orch.remove_account(&exhausted.id).unwrap();

    let db = orch.db.clone();
    let services = orch.services.clone();
    let config_dir = orch.config_dir.clone();
    let secrets = ModelHost::account_secrets(&orch).unwrap();
    drop(orch);
    let restarted = OrchestratorBuilder::new(
        db,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .provider_secrets(secrets)
    .build();

    assert_eq!(
        restarted
            .get_project_overrides("project")
            .and_then(|overrides| overrides.anthropic_account_id),
        None
    );
    let (selected_id, identity) = restarted
        .select_routed_identity(
            RoutedProvider::Claude,
            Some("project"),
            None,
            None,
            Some("opus"),
        )
        .expect("global headroom keeps Opus routable");
    assert_eq!(selected_id, healthy.id);
    assert!(matches!(
        identity.claude_auth,
        Some(cairn_core::credentials::ClaudeAuth::ManagedProfile { .. })
    ));
    assert!(
        restarted
            .select_routed_identity(
                RoutedProvider::Claude,
                Some("project"),
                None,
                None,
                Some("fable")
            )
            .is_none(),
        "a Fable-only empty window constrains Fable"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn claude_probe_paused_before_commit_cannot_publish_after_account_removal() {
    let orch = test_orchestrator().await;
    let account = orch
        .add_account(
            ApiProvider::Anthropic,
            "Removed while probing".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    let captured_generation =
        orch.subscriptions()
            .credential_generation(&orch, RoutedProvider::Claude, &account.id);
    let snapshot = cairn_models::types::usage::ProviderUsageSnapshot {
        backend: "claude".to_string(),
        source: "claude_usage_oauth".to_string(),
        captured_at: 1,
        windows: vec![usage_window("weekly", None, 90.0)],
        ..Default::default()
    };

    orch.remove_account(&account.id).unwrap();
    assert!(orch
        .apply_captured_account_usage_if_current(
            RoutedProvider::Claude,
            &account.id,
            captured_generation,
            snapshot,
        )
        .is_err());
    assert!(!orch
        .provider_usage_snapshots
        .read()
        .unwrap()
        .contains_key(&("claude".to_string(), Some(account.id))));
}

#[tokio::test(flavor = "multi_thread")]
async fn old_claude_probe_cannot_commit_after_credential_generation_changes() {
    let generations = Arc::new(Generations::default());
    let orch = test_orchestrator_with(generations.clone()).await;
    let account = orch
        .add_account(
            ApiProvider::Anthropic,
            "Claude".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .expect("profile added");
    generations.set("generation-a");
    let generation_a =
        orch.subscriptions()
            .credential_generation(&orch, RoutedProvider::Claude, &account.id);
    generations.set("generation-b");
    let stale = cairn_models::types::usage::ProviderUsageSnapshot {
        backend: "claude".to_string(),
        source: "claude_usage_oauth".to_string(),
        captured_at: 1,
        windows: vec![cairn_models::types::usage::ProviderUsageWindow {
            id: "session".to_string(),
            label: "Current session".to_string(),
            scope: cairn_models::types::usage::ProviderUsageScope::Session,
            scope_target: None,
            used_percent: 100.0,
            remaining_percent: 0.0,
            resets_at: Some(i64::MAX),
            reset_at_text: None,
            window_duration_mins: None,
        }],
        ..Default::default()
    };

    orch.apply_captured_account_usage_if_current(
        RoutedProvider::Claude,
        &account.id,
        generation_a,
        stale,
    )
    .expect("stale completion is ignored");

    let stored = orch.provider_metadata().unwrap().unwrap();
    assert!(stored
        .accounts
        .iter()
        .find(|candidate| candidate.id == account.id)
        .unwrap()
        .health
        .is_none());
    assert!(!orch
        .provider_usage_snapshots
        .read()
        .unwrap()
        .contains_key(&("claude".to_string(), Some(account.id))));
}

// WHY: discovery's blocking HTTP clients may not run on a runtime thread.
async fn await_full_catalog_refresh(orch: &Orchestrator) {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || orch.refresh_model_catalog())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_test_orchestrator_does_not_rediscover_models_when_an_account_is_added() {
    let orch = test_orchestrator().await;
    assert!(!orch.enabled_providers().is_empty());

    orch.add_account(
        ApiProvider::OpenAI,
        "Key".to_string(),
        ProviderAuth::ApiKey {
            value: "sk-test".to_string(),
        },
        None,
    )
    .unwrap();
    await_full_catalog_refresh(&orch).await;

    assert!(
        orch.get_model_catalog().is_empty(),
        "a test orchestrator rediscovered models: {:?}",
        orch.get_model_catalog()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_opted_in_test_orchestrator_rediscovers_its_enabled_providers() {
    use cairn_core::credentials::{CustomModelPolicy, CustomProtocol, CustomSampling};
    let orch = test_builder().await.catalog_rediscovery(true).build();
    let mut store =
        cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir);
    store.add_account(
        ApiProvider::Anthropic,
        "Key".to_string(),
        ProviderAuth::ApiKey {
            value: "sk-ant-test".to_string(),
        },
        None,
        0,
    );
    let account = store.add_account(
        ApiProvider::Custom,
        "Local".to_string(),
        ProviderAuth::custom_endpoint(
            "http://127.0.0.1:9/v1",
            CustomProtocol::OpenAiChatCompletions,
            None,
            &[],
            CustomModelPolicy::Explicit {
                ids: vec!["local-model".to_string()],
            },
            CustomSampling::default(),
            32_768,
        )
        .unwrap(),
        None,
        0,
    );
    orch.seed_provider_accounts(store.accounts).unwrap();
    let key = cairn_models::types::catalog::custom_key(&account.id);
    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".to_string(), key.clone()]),
        ..Default::default()
    })
    .unwrap();

    await_full_catalog_refresh(&orch).await;

    let catalog = orch.get_model_catalog();
    let inference = cairn_core::internal::backends::inference::INFERENCE_BACKEND_KEY;
    assert!(catalog.iter().any(|entry| entry.backend == inference));
    let mut found: Vec<(&str, Option<&str>)> = catalog
        .iter()
        .filter(|entry| entry.backend != inference)
        .map(|entry| (entry.backend.as_str(), entry.error.as_deref()))
        .collect();
    found.sort();
    let mut expected = vec![("claude", None), (key.as_str(), None)];
    expected.sort();
    assert_eq!(found, expected);
    assert!(catalog
        .iter()
        .find(|entry| entry.backend == key)
        .unwrap()
        .models
        .iter()
        .any(|model| model.id == "local-model"));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn claude_models_follow_configured_accounts_not_the_ambient_login() {
    let mut orch = test_orchestrator().await;
    let claude = cairn_models::managed::testing::installed_release(
        &cairn_models::managed::claude::CLAUDE,
        &orch.config_dir.join("managed"),
        r#"if [ -z "$CLAUDE_CONFIG_DIR" ] || [ -f "$CLAUDE_CONFIG_DIR/.signed-in" ]; then
  echo '{"loggedIn":true}'
else
  echo '{"loggedIn":false}'
fi"#,
    );
    orch.models_runtime = cairn_core::internal::orchestrator::models::ModelRuntime::local(
        orch.services.process.clone(),
        cairn_models::managed::ManagedTools {
            codex: std::sync::Arc::new(cairn_models::managed::ManagedTool::for_host(
                &cairn_models::managed::codex::CODEX,
            )),
            claude: std::sync::Arc::new(claude),
            agy: std::sync::Arc::new(cairn_models::managed::ManagedTool::for_host(
                &cairn_models::managed::agy::AGY,
            )),
        },
    );
    let discover = || cairn_core::internal::backends::claude::discover_catalog_blocking(&orch);

    let (models, error) = discover();
    assert!(models.is_empty(), "an ambient login is not a credential");
    assert!(error
        .unwrap()
        .message
        .contains("No Claude account is configured"));

    let profile = orch
        .add_account(
            ApiProvider::Anthropic,
            "Claude".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    let (models, error) = discover();
    assert!(models.is_empty(), "a profile that is not signed in");
    assert!(error.unwrap().message.contains("signed in"));

    TempHomes::new(orch.config_dir.join("claude-profiles")).sign_in(&profile.id);
    let (models, error) = discover();
    assert_eq!(error, None);
    assert!(models.iter().any(|model| model.id == "sonnet"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claude_api_key_offers_models_without_probing_the_cli() {
    let orch = test_orchestrator().await;
    orch.add_account(
        ApiProvider::Anthropic,
        "Key".to_string(),
        ProviderAuth::ApiKey {
            value: "sk-ant-test".to_string(),
        },
        None,
    )
    .unwrap();

    let (models, error) = cairn_core::internal::backends::claude::discover_catalog_blocking(&orch);
    assert_eq!(error, None);
    assert!(!models.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn stored_provider_metadata_is_stamped_with_the_config_root() {
    let orch = test_orchestrator().await;

    orch.edit_provider_metadata(|metadata| {
        metadata.config_dir = std::path::PathBuf::new();
        Ok(((), true))
    })
    .expect("saving provider metadata should succeed");

    let stored = orch
        .provider_metadata()
        .unwrap()
        .expect("provider metadata is stored");
    assert_eq!(stored.config_dir, orch.config_dir);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn fresh_codex_catalog_follows_sign_in_not_an_ambient_home() {
    use cairn_models::interface::{ModelScope, Models};
    use cairn_models::managed::{testing::installed_release, ManagedTool, ManagedTools};

    let mut orch = test_builder()
        .await
        .subscriptions(Arc::new(
            cairn_models::subscription::testing::RenewingCodex::default(),
        ))
        .build();
    let codex = installed_release(
        &cairn_models::managed::codex::CODEX,
        &orch.config_dir.join("managed"),
        r#"logged_in=no
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) printf '%s\n' '{"id":1,"result":{}}' ;;
    *'"method":"account/login/start"'*)
      case "$line" in
        *'"chatgptAccountId":"acct-catalog"'*) logged_in=yes ;;
      esac
      printf '%s\n' '{"id":3,"result":{}}' ;;
    *'"method":"model/list"'*)
      if [ "$logged_in" = yes ] && [ ! -f "$(dirname "$0")/empty-list" ]; then
        printf '%s\n' '{"id":2,"result":{"data":[{"id":"gpt-5.6-terra","model":"gpt-5.6-terra","displayName":"Terra"}]}}'
      else
        printf '%s\n' '{"id":2,"result":{"data":[]}}'
      fi ;;
  esac
done"#,
    );
    let empty_listing = codex
        .installed()
        .unwrap()
        .path
        .parent()
        .unwrap()
        .join("empty-list");
    orch.models_runtime = cairn_core::internal::orchestrator::models::ModelRuntime::local(
        orch.services.process.clone(),
        ManagedTools {
            codex: Arc::new(codex),
            claude: Arc::new(ManagedTool::for_host(
                &cairn_models::managed::claude::CLAUDE,
            )),
            agy: Arc::new(ManagedTool::for_host(&cairn_models::managed::agy::AGY)),
        },
    );
    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(vec!["claude".into(), "codex".into()]),
        ..Default::default()
    })
    .unwrap();

    let before = orch
        .run_provider_model_catalog_refresh("codex")
        .await
        .unwrap();
    assert!(
        before.models.is_empty(),
        "no unauthenticated inventory is offered"
    );
    assert!(before.error.is_some());
    assert_eq!(before.refreshed_at, None, "no successful discovery yet");

    let (settled, completed) = std::sync::mpsc::channel();
    let mut emitter = cairn_core_base::services::testing::MockEventEmitter::new();
    emitter.expect_emit().returning(move |event, payload| {
        if event == "config-changed" && payload["entity_type"] == "model_catalog" {
            let _ = settled.send(());
        }
        Ok(())
    });
    orch.services = Arc::new(cairn_core_base::services::Services {
        emitter: Arc::new(emitter),
        ..(*orch.services).clone()
    });
    orch.catalog_rediscovery = true;
    orch.upsert_codex_oauth_account(
        "Codex".into(),
        codex_auth_json("acct-catalog", "catalog@example.com", "refresh-fixture"),
        None,
        &cairn_models::subscription::SignInTarget::NewOrMatching,
    )
    .unwrap();
    tokio::task::spawn_blocking(move || {
        completed
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("sign-in must schedule and finish catalog rediscovery")
    })
    .await
    .unwrap();
    let after = orch
        .get_model_catalog()
        .into_iter()
        .find(|catalog| catalog.backend == "codex")
        .unwrap();
    assert_eq!(after.error, None);
    assert!(after.refreshed_at.is_some());
    assert!(after
        .models
        .iter()
        .any(|model| model.model == "gpt-5.6-terra"));
    assert!(!after.models.iter().any(|model| model.model == "gpt-5.5"));
    let catalog = orch.catalog(&ModelScope::workspace()).unwrap();
    assert!(catalog
        .providers
        .iter()
        .find(|p| p.descriptor.key == "codex")
        .unwrap()
        .models
        .as_ref()
        .unwrap()
        .models
        .iter()
        .any(|model| model.model == "gpt-5.6-terra"));

    std::fs::write(empty_listing, "").unwrap();
    let failed = orch
        .run_provider_model_catalog_refresh("codex")
        .await
        .unwrap();
    assert_eq!(failed.refreshed_at, after.refreshed_at);
    assert!(failed
        .models
        .iter()
        .any(|model| model.model == "gpt-5.6-terra"));
}

fn openai_oauth_accounts(orch: &Orchestrator) -> Vec<ProviderAccount<SecretRef>> {
    orch.provider_metadata()
        .unwrap()
        .map(|metadata| metadata.store.accounts)
        .unwrap_or_default()
        .into_iter()
        .filter(|account| {
            account.api_provider == ApiProvider::OpenAI
                && matches!(account.auth, ProviderAuth::OAuthToken { .. })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_chatgpt_login_does_not_evict_the_first() {
    let orch = test_orchestrator().await;

    let first = orch
        .upsert_codex_oauth_account(
            "Codex OAuth".to_string(),
            codex_auth_json("acct-one", "one@example.com", "refresh-one"),
            None,
            &cairn_models::subscription::SignInTarget::NewOrMatching,
        )
        .expect("first account stored");
    let second = orch
        .upsert_codex_oauth_account(
            "Codex OAuth".to_string(),
            codex_auth_json("acct-two", "two@example.com", "refresh-two"),
            None,
            &cairn_models::subscription::SignInTarget::NewOrMatching,
        )
        .expect("second account stored");

    assert_ne!(first.id, second.id);
    let accounts = openai_oauth_accounts(&orch);
    assert_eq!(accounts.len(), 2, "both subscriptions persist");
    assert_eq!(
        accounts
            .iter()
            .filter_map(|account| account.email.clone())
            .collect::<Vec<_>>(),
        vec!["one@example.com".to_string(), "two@example.com".to_string()],
        "each account keeps its own identity"
    );
    assert_ne!(
        accounts[0].sort_order, accounts[1].sort_order,
        "the newcomer takes its own priority slot"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reconnecting_a_chatgpt_account_replaces_its_credential_in_place() {
    let orch = test_orchestrator().await;

    orch.upsert_codex_oauth_account(
        "Codex OAuth".to_string(),
        codex_auth_json("acct-other", "other@example.com", "refresh-other"),
        None,
        &cairn_models::subscription::SignInTarget::NewOrMatching,
    )
    .expect("unrelated account stored");
    let first = orch
        .upsert_codex_oauth_account(
            "Codex OAuth".to_string(),
            codex_auth_json("acct-one", "one@example.com", "refresh-one"),
            None,
            &cairn_models::subscription::SignInTarget::NewOrMatching,
        )
        .expect("account stored");

    let reconnected_json = codex_auth_json("acct-one", "renamed@example.com", "refresh-two");
    let reconnected = orch
        .upsert_codex_oauth_account(
            "Codex OAuth".to_string(),
            reconnected_json.clone(),
            None,
            &cairn_models::subscription::SignInTarget::NewOrMatching,
        )
        .expect("account reconnected");

    assert_eq!(
        reconnected.id, first.id,
        "the same ChatGPT account keeps its Cairn account"
    );
    let accounts = openai_oauth_accounts(&orch);
    assert_eq!(accounts.len(), 2, "reconnecting adds nothing");
    let stored = accounts
        .iter()
        .find(|account| account.id == first.id)
        .expect("the reconnected account is still stored");
    let secrets = ModelHost::account_secrets(&orch).unwrap();
    let Ok(ProviderAuth::OAuthToken { value }) = stored.resolve_brokered_auth(&*secrets, "test")
    else {
        panic!("expected a readable OAuth credential");
    };
    assert_eq!(
        value.expose(),
        reconnected_json,
        "the newly issued credential replaced the retired one"
    );
    assert_eq!(stored.email.as_deref(), Some("renamed@example.com"));
    assert_eq!(stored.plan.as_deref(), Some("pro"));
    assert!(
        accounts
            .iter()
            .any(|account| account.email.as_deref() == Some("other@example.com")),
        "the other subscription is untouched"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_credential_without_a_chatgpt_account_id_is_refused() {
    let orch = test_orchestrator().await;

    let stored = orch.upsert_codex_oauth_account(
        "Codex OAuth".to_string(),
        serde_json::json!({ "auth_mode": "chatgpt", "tokens": {} }).to_string(),
        None,
        &cairn_models::subscription::SignInTarget::NewOrMatching,
    );

    assert!(stored.is_err());
    assert!(openai_oauth_accounts(&orch).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_claude_reauth_preserves_identity_and_invalidates_old_generation_health() {
    let orch = test_orchestrator().await;
    let first = orch
        .add_account(
            ApiProvider::Anthropic,
            "First".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .expect("first profile added");
    let refreshed = orch
        .add_account(
            ApiProvider::Anthropic,
            "Second".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .expect("profile added");
    let project_override = AccountOverrides {
        anthropic_account_id: Some(refreshed.id.clone()),
        ..Default::default()
    };
    orch.set_project_overrides("project-1", Some(project_override))
        .expect("project override stored");
    orch.record_account_health(
        &refreshed.id,
        vec![cairn_models::types::usage::ProviderUsageWindow {
            id: "session".to_string(),
            label: "Current session".to_string(),
            scope: cairn_models::types::usage::ProviderUsageScope::Session,
            scope_target: None,
            used_percent: 100.0,
            remaining_percent: 0.0,
            resets_at: Some(i64::MAX),
            reset_at_text: None,
            window_duration_mins: None,
        }],
        Some(cairn_core::credentials::AccountBlock::Declared(i64::MAX)),
    )
    .expect("old health recorded");
    orch.store_provider_account_usage_snapshot(
        Some(refreshed.id.clone()),
        cairn_models::types::usage::ProviderUsageSnapshot::error(
            "claude",
            "claude_usage_oauth",
            "old credential error",
            None,
        ),
    );

    let before = orch.provider_metadata().unwrap().unwrap();
    let before_order = before
        .accounts
        .iter()
        .map(|account| (account.id.clone(), account.sort_order))
        .collect::<Vec<_>>();
    let connected = orch
        .update_account_metadata(
            &refreshed.id,
            Some("same@example.com".to_string()),
            Some("max".to_string()),
        )
        .expect("profile re-authenticated");

    assert_eq!(connected.id, refreshed.id);
    let after = orch.provider_metadata().unwrap().unwrap();
    assert_eq!(after.accounts.len(), 2, "re-auth adds no duplicate");
    assert_eq!(
        after
            .accounts
            .iter()
            .map(|account| (account.id.clone(), account.sort_order))
            .collect::<Vec<_>>(),
        before_order,
        "account identity and ordering survive"
    );
    assert!(after
        .accounts
        .iter()
        .find(|account| account.id == refreshed.id)
        .unwrap()
        .health
        .is_none());
    assert_eq!(
        orch.get_project_overrides("project-1")
            .and_then(|overrides| overrides.anthropic_account_id),
        Some(refreshed.id.clone()),
        "project override keeps the durable account id"
    );
    assert!(orch.is_managed_claude_account(&refreshed.id, Some("project-1")));
    assert!(orch.is_managed_claude_account(&first.id, None));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sticky_hold_survives_usage_refresh_until_explicitly_cleared() {
    let orch = test_orchestrator().await;
    let account = orch
        .add_account(
            ApiProvider::Anthropic,
            "Claude".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .expect("profile added");

    orch.record_account_hold(
        &account.id,
        cairn_core::credentials::AccountHoldKind::Credits,
        "credits_required".to_string(),
    )
    .expect("hold stored");
    orch.record_account_health(&account.id, vec![usage_window("weekly", None, 75.0)], None)
        .expect("usage refresh stored");
    assert!(
        !orch.admit_terms_reprobe(&account.id).unwrap(),
        "a terms re-probe never lifts a credits hold"
    );

    let store = orch.provider_metadata().unwrap().unwrap();
    assert!(store
        .accounts
        .iter()
        .find(|candidate| candidate.id == account.id)
        .unwrap()
        .health
        .as_ref()
        .unwrap()
        .held
        .is_some());
    assert!(store
        .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, i64::MAX)
        .into_iter()
        .next()
        .is_none());

    orch.clear_account_hold(&account.id)
        .expect("operator retry clears the hold");
    let cleared = orch.provider_metadata().unwrap().unwrap();
    let health = cleared
        .accounts
        .iter()
        .find(|candidate| candidate.id == account.id)
        .unwrap()
        .health
        .as_ref()
        .unwrap();
    assert!(health.held.is_none());
    assert_eq!(health.windows[0].remaining_percent, 75.0);
    assert!(cleared
        .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, i64::MAX)
        .into_iter()
        .next()
        .is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reading_carries_when_it_was_observed_even_when_nothing_changed() {
    use cairn_models::types::usage::ProviderUsageSnapshot;

    let orch = test_orchestrator().await;
    let id = orch
        .add_account(
            ApiProvider::Anthropic,
            "Max".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap()
        .id;
    let now = chrono::Utc::now().timestamp();
    let week = usage_window("secondary", None, 80.0);
    let mut session = usage_window("primary", None, 90.0);
    session.scope = cairn_models::types::usage::ProviderUsageScope::RollingWindow;
    session.window_duration_mins = Some(300);
    let observed = |at: i64, windows: Vec<_>| ProviderUsageSnapshot {
        backend: "codex".into(),
        captured_at: at,
        windows,
        ..Default::default()
    };
    let health = || {
        orch.provider_metadata().unwrap().unwrap().accounts[0]
            .health
            .clone()
            .unwrap()
    };

    orch.record_codex_account_usage(&id, observed(now - 7_200, vec![week.clone()]))
        .unwrap();
    assert_eq!(health().windows_captured_at, Some(now - 7_200));
    orch.record_codex_account_usage(&id, observed(now - 30, vec![week.clone()]))
        .unwrap();
    assert_eq!(
        health().windows_captured_at,
        Some(now - 30),
        "unchanged usage was observed again"
    );
    orch.apply_captured_account_usage(&id, observed(now - 20, vec![week]))
        .unwrap();
    assert_eq!(health().windows_captured_at, Some(now - 20));

    orch.record_codex_account_usage(&id, observed(now - 10, vec![session.clone()]))
        .unwrap();
    assert_eq!(
        health().windows,
        vec![session],
        "a week the push omits is not carried into its reading"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn usage_probe_authentication_failure_cannot_overwrite_good_health() {
    let orch = test_orchestrator().await;
    let account = orch
        .add_account(
            ApiProvider::Anthropic,
            "Claude".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .expect("profile added");
    let windows = vec![cairn_models::types::usage::ProviderUsageWindow {
        id: "weekly".to_string(),
        label: "Current week".to_string(),
        scope: cairn_models::types::usage::ProviderUsageScope::Weekly,
        scope_target: None,
        used_percent: 20.0,
        remaining_percent: 80.0,
        resets_at: Some(i64::MAX),
        reset_at_text: None,
        window_duration_mins: None,
    }];
    orch.record_account_health(&account.id, windows.clone(), None)
        .expect("good health stored");
    orch.apply_captured_account_usage(
        &account.id,
        cairn_models::types::usage::ProviderUsageSnapshot::error(
            "claude",
            "claude_usage_oauth",
            "usage probe could not authenticate",
            None,
        ),
    )
    .expect("windowless probe errors are non-blocking");

    let health = orch
        .provider_metadata()
        .unwrap()
        .unwrap()
        .store
        .accounts
        .into_iter()
        .find(|candidate| candidate.id == account.id)
        .unwrap()
        .health
        .unwrap();
    assert_eq!(health.windows, windows);
    assert_eq!(
        orch.provider_usage_snapshots
            .read()
            .unwrap()
            .get(&("claude".to_string(), Some(account.id.clone())))
            .and_then(|snapshot| snapshot.error.as_deref()),
        Some("usage probe could not authenticate")
    );

    use cairn_models::types::usage::{ProviderUsageErrorKind, ProviderUsageSnapshot};

    let expired = format!("acc_{}", uuid::Uuid::new_v4());
    let other = format!("acc_{}", uuid::Uuid::new_v4());
    orch.edit_provider_metadata(|metadata| {
        metadata.register_agy_profile(expired.clone(), "expired@example.com", None, 1)?;
        metadata.register_agy_profile(other.clone(), "other@example.com", None, 1)?;
        Ok(((), true))
    })
    .unwrap();
    for id in [&expired, &other] {
        orch.record_account_health(id, windows.clone(), None)
            .unwrap();
    }
    let mut refusal = ProviderUsageSnapshot::error("agy", "agy_usage", "signed out", None);
    refusal.error_kind = Some(ProviderUsageErrorKind::UsageProbeAuthentication);
    orch.apply_captured_account_usage(&expired, refusal)
        .unwrap();
    orch.apply_captured_account_usage(
        &expired,
        ProviderUsageSnapshot {
            backend: "agy".into(),
            windows,
            ..Default::default()
        },
    )
    .unwrap();
    let store = orch.provider_metadata().unwrap().unwrap();
    for (id, expected) in [(expired, true), (other, false)] {
        let hold = store
            .accounts
            .iter()
            .find(|account| account.id == id)
            .unwrap()
            .health
            .as_ref()
            .and_then(|health| health.held.as_ref());
        assert_eq!(
            hold.map(|hold| hold.kind),
            expected.then_some(cairn_core::credentials::AccountHoldKind::SignInExpired)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn claude_homes_are_adopted_only_when_logins_become_readable() {
    let subscriptions = Arc::new(Generations::default());
    let orch = test_orchestrator_with(subscriptions.clone()).await;
    let adoptions = || subscriptions.1.load(std::sync::atomic::Ordering::SeqCst);
    let unreadable = orch.config_dir.join("credentials.yaml");
    std::fs::write(&unreadable, "version: 2\n").unwrap();
    for logins_readable in [false, true] {
        orch.advance_provider_startup(logins_readable);
        assert_eq!(adoptions(), 0, "the accounts cannot be read");
    }
    std::fs::remove_file(&unreadable).unwrap();
    for (logins_readable, adopted) in [(false, 0), (true, 1), (true, 1), (false, 1), (true, 2)] {
        orch.advance_provider_startup(logins_readable);
        assert_eq!(adoptions(), adopted);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn codex_discovery_tells_unreadable_accounts_from_no_sign_in() {
    let orch = test_orchestrator_with(Arc::new(Unsubscribed)).await;
    let discover = || {
        let orch = orch.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                orch.refresh_provider_model_catalog_blocking("codex").error
            })
            .await
            .unwrap()
            .unwrap()
        }
    };
    let unreadable = orch.config_dir.join("credentials.yaml");
    std::fs::write(&unreadable, "version: 2\n").unwrap();
    let refusal = orch.provider_metadata().err().unwrap();
    assert_eq!(discover().await, refusal);
    std::fs::remove_file(&unreadable).unwrap();
    let signed_out = discover().await;
    assert!(signed_out.contains("Sign in to Codex"), "{signed_out}");
}
