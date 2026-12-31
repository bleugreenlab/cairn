use super::*;
use tempfile::TempDir;

fn roundtrip_saved<T>(
    dir: &TempDir,
    save: impl FnOnce(&Path) -> Result<(), String>,
    load: impl FnOnce(&Path) -> Result<Option<T>, String>,
) -> T {
    save(dir.path()).unwrap();
    load(dir.path()).unwrap().unwrap()
}

fn configured_account(
    id: &str,
    label: &str,
    api_provider: ApiProvider,
    auth: ProviderAuth,
    sort_order: i32,
    created_at: i64,
    last_used_at: Option<i64>,
) -> ProviderAccount {
    ProviderAccount {
        id: id.to_string(),
        label: label.to_string(),
        api_provider,
        source: AccountSource::Configured,
        auth,
        project_id: None,
        sort_order,
        created_at,
        last_used_at,
        email: None,
        plan: None,
        plan_choice: None,
        health: None,
    }
}

fn api_key_account(
    id: &str,
    label: &str,
    api_provider: ApiProvider,
    value: &str,
    sort_order: i32,
    created_at: i64,
    last_used_at: Option<i64>,
) -> ProviderAccount {
    configured_account(
        id,
        label,
        api_provider,
        ProviderAuth::ApiKey {
            value: value.to_string(),
        },
        sort_order,
        created_at,
        last_used_at,
    )
}

fn git_identity(id: &str, label: &str, name: &str, email: &str, sort_order: i32) -> GitIdentity {
    GitIdentity {
        id: id.to_string(),
        label: label.to_string(),
        name: name.to_string(),
        email: email.to_string(),
        sort_order,
    }
}

fn credential_store(
    user_id: &str,
    accounts: Vec<ProviderAccount>,
    git_identities: Vec<GitIdentity>,
) -> CredentialStore {
    CredentialStore {
        user_id: user_id.to_string(),
        accounts,
        git_identities,
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: std::path::PathBuf::new(),
    }
}

#[test]
fn agy_registry_is_host_local_and_credential_free() {
    let mut store = credential_store("local-user", Vec::new(), Vec::new());
    let id = format!("acc_{}", uuid::Uuid::new_v4());
    let info = store
        .register_agy_profile(id.clone(), " Alice@example.com ", Some("ultra".into()), 1)
        .unwrap();
    assert_eq!(info.auth_type, "agy_profile");
    assert_eq!(info.email.as_deref(), Some("Alice@example.com"));
    assert!(store
        .register_agy_profile(
            format!("acc_{}", uuid::Uuid::new_v4()),
            "alice@EXAMPLE.COM",
            None,
            2,
        )
        .is_err());
    store.project_overrides.insert(
        "project".into(),
        store.provider_account_overrides("agy", &id).unwrap(),
    );

    let machine = get_machine_id();
    let here = crate::crypto::machine_marker(&machine);
    let saved = store_to_v2_file(&store, &machine).unwrap();
    let json = serde_json::to_string(&saved).unwrap();
    let public = serde_json::to_string(&info).unwrap();
    assert!(json.contains(&here));
    assert!(!json.contains(&machine));
    assert!(!public.contains(&here));
    assert!(!public.contains(&machine));
    assert!(!public.contains("apiKey"));
    let (remote, _) = store_from_v2_file(
        serde_json::from_str(&json.replace(&here, "other-host")).unwrap(),
        &machine,
    )
    .unwrap();
    assert!(!remote.routes_any(crate::RoutedProvider::Agy, Some("project")));

    let (mut local, _) =
        store_from_v2_file(serde_json::from_str(&json).unwrap(), &machine).unwrap();
    assert_eq!(
        local.routed_project_override(crate::RoutedProvider::Agy, Some("project")),
        Some(id.as_str())
    );
    assert!(local.accounts.iter().any(|account| account.id == id));
    assert!(!local.routes_any(crate::RoutedProvider::Agy, Some("project")));
    assert!(local
        .eligible_routed_accounts(
            crate::RoutedProvider::Agy,
            Some("project"),
            Some(&id),
            None,
            None,
            2
        )
        .into_iter()
        .next()
        .is_none());
    assert!(local
        .eligible_routed_api_key_fallback(crate::RoutedProvider::Agy, None, None, None, 2)
        .is_none());
    local.remove_account(&id).unwrap();
    assert_eq!(
        local.routed_project_override(crate::RoutedProvider::Agy, Some("project")),
        None
    );

    for auth in [
        ProviderAuth::ApiKey {
            value: "fake".into(),
        },
        ProviderAuth::OAuthToken {
            value: "fake".into(),
        },
    ] {
        local.add_account(ApiProvider::Agy, "Invalid".into(), auth, None, 2);
        assert!(store_to_v2_file(&local, &machine).is_err());
        local.accounts.clear();
    }
}

#[test]
fn an_account_signed_in_on_another_machine_survives_a_save_here() {
    let dir = TempDir::new().unwrap();
    let id = format!("acc_{}", uuid::Uuid::new_v4());
    let mut store = credential_store("user", Vec::new(), Vec::new());
    store
        .register_agy_profile(id.clone(), "owner@example.test", None, 1)
        .unwrap();
    store.accounts[0].auth = ProviderAuth::AgyProfile {
        host_id: "the-mac".into(),
    };
    save_credential_store(dir.path(), &store).unwrap();

    for _ in 0..2 {
        let loaded = load_credential_store(dir.path()).unwrap().unwrap();
        let account = &loaded.accounts[0];
        assert!(
            matches!(&account.auth, ProviderAuth::AgyProfile { host_id } if host_id == "the-mac")
        );
        assert_eq!(
            account.hold().unwrap().kind,
            crate::AccountHoldKind::SignedInElsewhere
        );
        assert!(
            account.health.is_none(),
            "the state is never saved as a hold"
        );
        assert!(!loaded.routes_any(crate::RoutedProvider::Agy, None));
        save_credential_store(dir.path(), &loaded).unwrap();
    }

    let mut back = load_credential_store(dir.path()).unwrap().unwrap();
    back.accounts[0].auth = ProviderAuth::AgyProfile {
        host_id: get_machine_id(),
    };
    assert!(back.accounts[0].hold().is_none());
}

#[test]
fn test_v2_save_and_load_roundtrip() {
    let dir = TempDir::new().unwrap();

    let store = credential_store(
        "local-test-123",
        vec![api_key_account(
            "acc_1",
            "Test Anthropic",
            ApiProvider::Anthropic,
            "sk-ant-test-key",
            0,
            1000,
            None,
        )],
        vec![git_identity(
            "gi_1",
            "Personal",
            "Test User",
            "test@example.com",
            0,
        )],
    );
    let loaded = roundtrip_saved(
        &dir,
        |path| save_credential_store(path, &store),
        load_credential_store,
    );

    assert_eq!(loaded.accounts.len(), 1);
    match &loaded.accounts[0].auth {
        ProviderAuth::ApiKey { value } => assert_eq!(value, "sk-ant-test-key"),
        other => panic!("Expected ApiKey, got {:?}", other),
    }
}

#[test]
fn test_v2_base_url_roundtrip_is_plaintext() {
    let dir = TempDir::new().unwrap();
    let url = "http://localhost:11434";
    let store = credential_store(
        "local-ollama",
        vec![configured_account(
            "acc_ollama",
            "Local Ollama",
            ApiProvider::Ollama,
            ProviderAuth::BaseUrl {
                url: url.to_string(),
            },
            0,
            1000,
            None,
        )],
        vec![],
    );

    let loaded = roundtrip_saved(
        &dir,
        |path| save_credential_store(path, &store),
        load_credential_store,
    );
    assert!(matches!(
        &loaded.accounts[0].auth,
        ProviderAuth::BaseUrl { url: loaded_url } if loaded_url == url
    ));

    let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(raw.contains("type: base_url"), "got: {raw}");
}

#[test]
fn an_actual_relay_target_encrypts_only_its_credential_on_disk() {
    let dir = TempDir::new().unwrap();
    let store = credential_store(
        "local-actual",
        vec![configured_account(
            "acc_actual",
            "Actual Relay",
            ApiProvider::Actual,
            ProviderAuth::ActualTarget {
                kind: ActualTargetKind::Relay,
                base_url: "https://api.actual.inc".to_string(),
                api_key: Some("ac_live_supersecret".to_string()),
                cluster_id: Some("cluster-7".to_string()),
            },
            0,
            1000,
            None,
        )],
        vec![],
    );

    let loaded = roundtrip_saved(
        &dir,
        |path| save_credential_store(path, &store),
        load_credential_store,
    );
    let ProviderAuth::ActualTarget {
        kind,
        base_url,
        api_key,
        cluster_id,
    } = &loaded.accounts[0].auth
    else {
        panic!(
            "expected an Actual target, got {:?}",
            loaded.accounts[0].auth
        );
    };
    assert_eq!(*kind, ActualTargetKind::Relay);
    assert_eq!(base_url, "https://api.actual.inc");
    assert_eq!(api_key.as_deref(), Some("ac_live_supersecret"));
    assert_eq!(cluster_id.as_deref(), Some("cluster-7"));

    let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(raw.contains("type: actual_target"), "got: {raw}");
    assert!(
        !raw.contains("ac_live_supersecret"),
        "the relay credential must not be written in plaintext: {raw}"
    );
    assert!(raw.contains("encryptedApiKey:"), "got: {raw}");
    assert!(raw.contains("clusterId: cluster-7"), "got: {raw}");
}

#[test]
fn test_v2_credentials_encrypted_on_disk() {
    let dir = TempDir::new().unwrap();
    let secret = "sk-ant-my-secret-token";

    let store = credential_store(
        "test",
        vec![api_key_account(
            "acc_1",
            "Test",
            ApiProvider::Anthropic,
            secret,
            0,
            0,
            None,
        )],
        vec![],
    );

    save_credential_store(dir.path(), &store).unwrap();

    let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(!raw.contains(secret), "Secret should be encrypted on disk");
    assert!(raw.contains("version: 2"), "Should be v2 format");
}

#[test]
fn claude_profile_tokens_are_encrypted_on_disk_and_round_trip() {
    let dir = TempDir::new().unwrap();
    let oauth = r#"{"accessToken":"at-SENTINEL","refreshToken":"rt-SENTINEL"}"#;
    let mut store = credential_store("test", vec![], vec![]);
    store.accounts.push(ProviderAccount {
        id: "acc_profile".into(),
        label: "Claude".into(),
        api_provider: ApiProvider::Anthropic,
        source: AccountSource::Configured,
        auth: ProviderAuth::ClaudeProfile {
            oauth: Some(oauth.into()),
        },
        project_id: None,
        sort_order: 0,
        created_at: 0,
        last_used_at: None,
        email: None,
        plan: None,
        plan_choice: None,
        health: None,
    });
    save_credential_store(dir.path(), &store).unwrap();

    let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(raw.contains("encryptedOauth"), "{raw}");
    assert!(!raw.contains("SENTINEL"), "tokens must be encrypted: {raw}");

    let loaded = load_credential_store(dir.path()).unwrap().unwrap();
    assert!(matches!(
        &loaded.accounts[0].auth,
        ProviderAuth::ClaudeProfile { oauth: Some(json) } if json == oauth
    ));
}

#[test]
fn legacy_anthropic_logins_are_retired_on_load_and_pruned_from_disk() {
    let dir = TempDir::new().unwrap();
    let machine_id = get_machine_id();
    let encrypted = encrypt_credential("sk-ant-setup-token", &machine_id).unwrap();
    let content = format!(
        r#"# Cairn Credentials (v2)
version: 2
userId: test-user
gitIdentities: []
accounts:
  - id: local_cli_anthropic
    label: Claude Code
    apiProvider: anthropic
    source: local_cli
    auth:
      type: local_cli
    sortOrder: 0
    createdAt: 0
  - id: acc_token
    label: Max subscription
    apiProvider: anthropic
    source: configured
    auth:
      type: oauth_token
      encrypted: {encrypted}
    sortOrder: 1
    createdAt: 0
  - id: acc_profile
    label: work@example.com
    apiProvider: anthropic
    source: configured
    auth:
      type: claude_profile
    sortOrder: 2
    createdAt: 0
"#
    );
    std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

    let store = load_credential_store(dir.path()).unwrap().unwrap();
    assert_eq!(
        store
            .accounts
            .iter()
            .map(|a| a.id.as_str())
            .collect::<Vec<_>>(),
        vec!["acc_profile"]
    );
    assert_eq!(
        store
            .retired_logins
            .iter()
            .map(|r| (r.label.as_str(), r.auth_type.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("Claude Code", "local_cli"),
            ("Max subscription", "oauth_token"),
        ]
    );

    let reloaded = load_credential_store(dir.path()).unwrap().unwrap();
    assert_eq!(reloaded.accounts.len(), 1);
    assert_eq!(reloaded.retired_logins.len(), 2);
    let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(!raw.contains("type: local_cli"), "got: {raw}");
    assert!(!raw.contains("source: local_cli"), "got: {raw}");
    assert!(!raw.contains("type: oauth_token"), "got: {raw}");
}

#[test]
fn a_retired_bginf_account_is_dropped_on_load_and_pruned_from_disk() {
    let dir = TempDir::new().unwrap();
    let machine_id = get_machine_id();
    let token = encrypt_credential("ctl-token", &machine_id).unwrap();
    let key = encrypt_credential("gh-token", &machine_id).unwrap();
    let content = format!(
        r#"version: 2
userId: test-user
gitIdentities: []
accounts:
  - id: acc_ctl
    label: bginf ctl
    apiProvider: bginf
    source: configured
    auth:
      type: api_key
      encrypted: {token}
    sortOrder: 0
    createdAt: 0
  - id: acc_gh
    label: GitHub
    apiProvider: github
    source: configured
    auth:
      type: api_key
      encrypted: {key}
    sortOrder: 0
    createdAt: 0
"#
    );
    std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

    let store = load_credential_store(dir.path()).unwrap().unwrap();
    assert_eq!(
        store
            .accounts
            .iter()
            .map(|a| a.id.as_str())
            .collect::<Vec<_>>(),
        vec!["acc_gh"]
    );
    assert!(store.retired_logins.is_empty());
    let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(
        !raw.contains("bginf"),
        "the pruned store is written back: {raw}"
    );
    assert!(serde_yaml::from_str::<ProviderFile>("nonsense").is_err());
}

#[test]
fn a_loaded_store_knows_the_root_it_came_from() {
    let dir = TempDir::new().unwrap();
    let store = credential_store("test", vec![], vec![]);
    save_credential_store(dir.path(), &store).unwrap();

    let loaded = load_credential_store(dir.path()).unwrap().unwrap();
    assert_eq!(loaded.config_dir, dir.path());
}

#[test]
fn an_image_endpoint_keeps_its_declared_capabilities_on_disk() {
    let declared = cairn_models_types::image::ImageCapabilities::openai_gpt_image();
    let auth = ProviderAuth::custom_endpoint(
        "https://api.openai.com/v1",
        CustomProtocol::OpenAiImages,
        Some("sk-secret-value"),
        &[],
        CustomModelPolicy::Explicit {
            ids: vec!["gpt-image-2".into()],
        },
        CustomSampling::default(),
        crate::DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
    )
    .unwrap()
    .with_image_capabilities(declared.clone());
    let store = CredentialStore {
        user_id: "local-1".to_string(),
        accounts: vec![configured_account(
            "acc_openai",
            "OpenAI Images",
            ApiProvider::Custom,
            auth,
            0,
            0,
            None,
        )],
        git_identities: vec![],
        project_overrides: Default::default(),
        retired_logins: vec![],
        config_dir: std::path::PathBuf::new(),
    };
    let yaml = serde_yaml::to_string(&store_to_v2_file(&store, "m").unwrap()).unwrap();
    let (restored, _) = store_from_v2_file(serde_yaml::from_str(&yaml).unwrap(), "m").unwrap();
    assert_eq!(
        restored.accounts[0].auth.image_capabilities(),
        Some(declared)
    );
}

#[test]
fn a_custom_endpoint_round_trips_with_its_secrets_sealed() {
    let machine = "test-machine";
    let auth = ProviderAuth::custom_endpoint(
        "http://10.10.10.83:8000",
        CustomProtocol::OpenAiChatCompletions,
        Some("sk-secret-value"),
        &[
            ("x-tenant".to_string(), "tenant-secret".to_string()),
            ("x-route".to_string(), "route-secret".to_string()),
        ],
        CustomModelPolicy::Explicit {
            ids: vec!["qwen3.8-27b".into()],
        },
        CustomSampling {
            repetition_penalty: Some(1.1),
            ..Default::default()
        },
        65_536,
    )
    .unwrap()
    .with_embedding_models(vec![crate::CustomEmbeddingModel {
        id: "qwen/qwen3-embedding-4b".into(),
        dims: 2560,
        widths: Default::default(),
    }])
    .unwrap();
    let account = configured_account(
        "acc_spark",
        "DGX Spark",
        ApiProvider::Custom,
        auth,
        0,
        0,
        None,
    );
    let store = CredentialStore {
        user_id: "local-1".to_string(),
        accounts: vec![account],
        git_identities: vec![],
        project_overrides: Default::default(),
        retired_logins: vec![],
        config_dir: std::path::PathBuf::new(),
    };

    let file = store_to_v2_file(&store, machine).unwrap();
    let yaml = serde_yaml::to_string(&file).unwrap();
    assert!(!yaml.contains("sk-secret-value"), "{yaml}");
    assert!(!yaml.contains("tenant-secret"), "{yaml}");
    assert!(!yaml.contains("route-secret"), "{yaml}");
    assert!(yaml.contains("x-tenant"), "{yaml}");

    let parsed: CredentialStoreFile = serde_yaml::from_str(&yaml).unwrap();
    let (restored, _) = store_from_v2_file(parsed, machine).unwrap();
    let restored = &restored.accounts[0];
    let ProviderAuth::CustomEndpoint {
        base_url,
        protocol,
        api_key,
        headers,
        models,
        sampling,
        max_output_tokens,
        embeddings,
        images,
    } = &restored.auth
    else {
        panic!("expected a custom endpoint");
    };
    assert_eq!(embeddings[0].dims, 2560);
    assert_eq!(*images, None);
    assert_eq!(base_url, "http://10.10.10.83:8000/v1");
    assert_eq!(*protocol, CustomProtocol::OpenAiChatCompletions);
    assert_eq!(api_key.as_deref(), Some("sk-secret-value"));
    assert_eq!(
        headers,
        &[
            CustomHeader {
                name: "x-tenant".into(),
                value: "tenant-secret".into()
            },
            CustomHeader {
                name: "x-route".into(),
                value: "route-secret".into()
            },
        ]
    );
    assert_eq!(
        models,
        &CustomModelPolicy::Explicit {
            ids: vec!["qwen3.8-27b".into()]
        }
    );
    assert_eq!(sampling.repetition_penalty, Some(1.1));
    assert_eq!(*max_output_tokens, 65_536);
}

#[test]
fn a_tampered_custom_endpoint_refuses_to_load() {
    let machine = "test-machine";
    let account = configured_account(
        "acc_spark",
        "DGX Spark",
        ApiProvider::Custom,
        ProviderAuth::custom_endpoint(
            "http://host:8000/v1",
            CustomProtocol::OpenAiChatCompletions,
            None,
            &[("x-tenant".to_string(), "tenant-secret".to_string())],
            CustomModelPolicy::Discover,
            CustomSampling::default(),
            super::default_custom_max_output_tokens(),
        )
        .unwrap(),
        0,
        0,
        None,
    );
    let store = CredentialStore {
        user_id: "local-1".to_string(),
        accounts: vec![account],
        git_identities: vec![],
        project_overrides: Default::default(),
        retired_logins: vec![],
        config_dir: std::path::PathBuf::new(),
    };
    let mut file = store_to_v2_file(&store, machine).unwrap();
    if let AuthFile::CustomEndpoint { header_names, .. } = &mut file.accounts[0].auth {
        header_names.push("x-injected".to_string());
    }
    store_from_v2_file(file, machine).expect_err("mismatched pairing");
}

#[test]
fn test_v2_openai_local_cli_accounts_are_ignored_on_load() {
    let dir = TempDir::new().unwrap();
    let content = r#"# Cairn Credentials (v2)
version: 2
userId: test-user
gitIdentities: []
accounts:
  - id: local_cli_openai
    label: Local CLI
    apiProvider: openai
    source: local_cli
    auth:
      type: local_cli
    sortOrder: 0
    createdAt: 0
"#;
    std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

    let store = load_credential_store(dir.path()).unwrap().unwrap();
    assert!(store.accounts.is_empty());
    assert!(store.retired_logins.is_empty());
}

#[test]
fn test_load_credential_store_nonexistent_returns_none() {
    let dir = TempDir::new().unwrap();
    let result = load_credential_store(dir.path()).unwrap();
    assert!(result.is_none());
}

#[test]
fn test_v2_oauth_token_alias_on_disk() {
    let dir = TempDir::new().unwrap();
    let machine_id = get_machine_id();
    let encrypted = encrypt_credential("my-oauth-token", &machine_id).unwrap();

    let content = format!(
        r#"# Cairn Credentials (v2)
version: 2
userId: test-user
gitIdentities: []
accounts:
  - id: acc_1
    label: Test
    apiProvider: openai
    source: configured
    auth:
      type: o_auth_token
      encrypted: {encrypted}
    sortOrder: 0
    createdAt: 1000
"#
    );
    std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

    let store = load_credential_store(dir.path())
        .expect("Failed to parse o_auth_token alias")
        .expect("Store should not be None");
    assert_eq!(store.accounts.len(), 1);
    match &store.accounts[0].auth {
        ProviderAuth::OAuthToken { value } => assert_eq!(value, "my-oauth-token"),
        other => panic!("Expected OAuthToken, got {:?}", other),
    }
}
#[test]
fn test_v1_migration_preserves_credentials() {
    let dir = TempDir::new().unwrap();

    let machine_id = get_machine_id();
    let v1_file = IdentityFileV1 {
        user_id: "local-v1-user".into(),
        email: "v1@example.com".into(),
        name: "V1 User".into(),
        claude_auth: Some(ClaudeAuthFile::ApiKey {
            encrypted: encrypt_credential("sk-ant-v1-key", &machine_id).unwrap(),
        }),
        codex_auth: Some(CodexAuthFile::OAuthToken {
            encrypted: encrypt_credential("codex-oauth-json", &machine_id).unwrap(),
        }),
        github_token: Some(encrypt_credential("ghp_test_token", &machine_id).unwrap()),
    };
    let yaml = serde_yaml::to_string(&v1_file).unwrap();
    let content = format!("# Cairn User Identity\n{}", yaml);
    std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

    let store = load_credential_store(dir.path()).unwrap().unwrap();

    assert_eq!(store.git_identities.len(), 1);
    assert_eq!(store.git_identities[0].email, "v1@example.com");

    assert_eq!(store.accounts.len(), 3);

    let anthropic = store
        .accounts
        .iter()
        .find(|a| a.api_provider == ApiProvider::Anthropic)
        .unwrap();
    match &anthropic.auth {
        ProviderAuth::ApiKey { value } => assert_eq!(value, "sk-ant-v1-key"),
        other => panic!("Expected ApiKey, got {:?}", other),
    }

    let openai = store
        .accounts
        .iter()
        .find(|a| a.api_provider == ApiProvider::OpenAI)
        .unwrap();
    match &openai.auth {
        ProviderAuth::OAuthToken { value } => assert_eq!(value, "codex-oauth-json"),
        other => panic!("Expected OAuthToken, got {:?}", other),
    }

    let github = store
        .accounts
        .iter()
        .find(|a| a.api_provider == ApiProvider::GitHub)
        .unwrap();
    match &github.auth {
        ProviderAuth::ApiKey { value } => assert_eq!(value, "ghp_test_token"),
        other => panic!("Expected ApiKey, got {:?}", other),
    }

    let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(raw.contains("version: 2"));
}
