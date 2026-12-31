use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use cairn_secret_store::custody::{KeyFileCustody, MemoryCustody};

use super::*;
use crate::credentials::{AccountSecrets, ApiProvider, ProviderAuth};
use crate::orchestrator::{Orchestrator, OrchestratorBuilder, ProviderReadiness};

const LIMIT: Duration = Duration::from_secs(30);

async fn orchestrator_at(
    home: &Path,
    data: &Path,
    secrets: Option<Arc<dyn AccountSecrets>>,
) -> Orchestrator {
    let builder = builder_at(home, data).await;
    match secrets {
        Some(secrets) => builder.provider_secrets(secrets),
        None => builder,
    }
    .build()
}

async fn builder_at(home: &Path, data: &Path) -> OrchestratorBuilder {
    std::fs::create_dir_all(data).unwrap();
    let db = LocalDb::open_migrated_for_test(data.join("orch.db"))
        .await
        .unwrap();
    let search = SearchIndex::open_or_create(data.join("search")).unwrap();
    OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), Arc::new(search))),
        Arc::new(TestServicesBuilder::new().build()),
        home.to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
}

fn try_again(orch: &Orchestrator) {
    let health = Health {
        _emitter: orch.services.emitter.clone(),
    };
    let hold = health
        .holds("")
        .into_iter()
        .find(|hold| hold.override_label.as_deref() == Some(RETRY_LABEL))
        .expect("the locked store offers another try");
    health.override_hold(&hold.id).unwrap();
}

async fn started_closed(
    custody: Arc<dyn KeyCustody>,
    root: &Path,
    close: impl FnOnce(),
) -> Orchestrator {
    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let open = Arc::new(SealedFileStore::open(
        &home,
        custody.clone(),
        DEFAULT_DEADLINE,
    ));
    let secrets = Arc::new(super::super::broker::store::BrokerAccountSecrets::over(
        open,
    ));
    orchestrator_at(&home, &root.join("before"), Some(secrets))
        .await
        .add_account(
            ApiProvider::OpenAI,
            "Key".into(),
            ProviderAuth::ApiKey {
                value: "synthetic-reopen".into(),
            },
            None,
        )
        .unwrap();
    close();
    let store = SealedFileStore::open(&home, custody, DEFAULT_DEADLINE);
    assert_ne!(store.state(), StoreState::Ready);
    assert!(STORE.set(Arc::new(store)).is_ok());

    let orch = orchestrator_at(&home, &root.join("after"), None).await;
    orch.catalog_discovery
        .stub_for_test(|_, _| (Vec::new(), None));
    orch.spawn_process_sweep();
    reaches(&orch, ProviderReadiness::Accounts).await;
    orch
}

async fn reaches(orch: &Orchestrator, wanted: ProviderReadiness) {
    let mut readiness = orch.provider_readiness();
    tokio::time::timeout(LIMIT, readiness.wait_for(|now| *now == wanted))
        .await
        .unwrap_or_else(|_| panic!("{wanted:?} is reached"))
        .unwrap();
}

async fn sign_ins_unavailable(orch: &Orchestrator) -> Option<String> {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || orch.sign_ins_unavailable("codex", None))
        .await
        .unwrap()
}

async fn opens_once_restored(lost: bool) {
    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap();
    let key = root.path().join("key/data.key");
    let aside = root.path().join("key/aside.key");
    let mode = |mode| {
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let custody = Arc::new(KeyFileCustody::new(&key));
    let orch = started_closed(custody, root.path(), || {
        if lost {
            std::fs::rename(&key, &aside).unwrap();
        } else {
            mode(0o644);
        }
    })
    .await;
    assert_eq!(STORE.get().unwrap().state() == StoreState::KeyLost, lost);
    assert!(sign_ins_unavailable(&orch).await.is_some());

    if lost {
        std::fs::rename(&aside, &key).unwrap();
    } else {
        mode(0o600);
    }
    reaches(&orch, ProviderReadiness::Logins).await;
    assert_eq!(sign_ins_unavailable(&orch).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_file_that_becomes_readable_opens_the_store_with_nobody_asking() {
    opens_once_restored(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_key_file_put_back_opens_the_store_with_nobody_asking() {
    opens_once_restored(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_holder_that_can_prompt_is_asked_only_by_try_again() {
    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let mut asked = 0;
    let orch = started_closed(custody.clone(), root.path(), || {
        custody.set_unavailable(Some("the keychain is locked"));
        asked = custody.loads();
    })
    .await;
    asked += 1;
    custody.set_unavailable(None);

    tokio::task::spawn_blocking(retry_providers_until_moved)
        .await
        .unwrap();
    for _ in 0..3 {
        assert!(sign_ins_unavailable(&orch).await.is_some());
    }
    assert_eq!(custody.loads(), asked, "only the opening read asked");
    assert_eq!(
        *orch.provider_readiness().borrow(),
        ProviderReadiness::Accounts
    );

    try_again(&orch);
    reaches(&orch, ProviderReadiness::Logins).await;
    assert_eq!(custody.loads(), asked + 1);
    assert_eq!(sign_ins_unavailable(&orch).await, None);
}

const CODEX_LISTING: &str = r#"while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) printf '%s\n' '{"id":1,"result":{}}' ;;
    *'"method":"account/login/start"'*) printf '%s\n' '{"id":3,"result":{}}' ;;
    *'"method":"model/list"'*)
      printf '%s\n' '{"id":2,"result":{"data":[{"id":"codex-model","model":"codex-model","displayName":"Codex"}]}}' ;;
  esac
done"#;

async fn serve_listings() -> String {
    use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode, Uri};
    use axum::response::IntoResponse;

    let app = axum::Router::new().fallback(|uri: Uri, headers: HeaderMap| async move {
        let listed = |id: &str| serde_json::json!({"data": [{"id": id}]}).to_string();
        let keyed = headers.contains_key(AUTHORIZATION);
        match (uri.path(), keyed) {
            ("/local/v1/models", false) => listed("local-model").into_response(),
            ("/relay/v1/models", true) => listed("relay-model").into_response(),
            ("/custom/models", true) => listed("custom-model").into_response(),
            ("/typesafe/models", true) => crate::backends::typesafe::testing::LISTING
                .to_string()
                .into_response(),
            _ => StatusCode::UNAUTHORIZED.into_response(),
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}

#[tokio::test(flavor = "multi_thread")]
async fn discovery_never_asks_a_locked_holder_and_lists_again_once_it_opens() {
    use crate::credentials::{ActualTargetKind, CustomModelPolicy, CustomProtocol, CustomSampling};
    use crate::models::UpdateSettings;
    use crate::orchestrator::catalog_discovery::DiscoveryTiming;
    use cairn_models::subscription::{testing::RenewingCodex, SignInTarget};
    use cairn_models::types::catalog::{custom_key, ProviderModelCatalog};

    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let base = serve_listings().await;
    crate::backends::typesafe::TEST_LISTING_BASE
        .set(format!("{base}/typesafe"))
        .unwrap();

    let custody = Arc::new(MemoryCustody::new());
    let open = Arc::new(SealedFileStore::open(
        &home,
        custody.clone(),
        DEFAULT_DEADLINE,
    ));
    let secrets = Arc::new(super::super::broker::store::BrokerAccountSecrets::over(
        open,
    ));
    let before = orchestrator_at(&home, &root.path().join("before"), Some(secrets)).await;
    let add = |provider, auth| {
        before
            .add_account(provider, "Fixture".into(), auth, None)
            .unwrap()
            .id
    };
    add(
        ApiProvider::TypeSafe,
        ProviderAuth::ApiKey {
            value: "synthetic-typesafe".into(),
        },
    );
    let actual = |kind, path: &str, key| {
        ProviderAuth::actual_target(kind, &format!("{base}/{path}"), key, None).unwrap()
    };
    add(
        ApiProvider::Actual,
        actual(ActualTargetKind::Local, "local", None),
    );
    let relay = add(
        ApiProvider::Actual,
        actual(ActualTargetKind::Relay, "relay", Some("synthetic-relay")),
    );
    let custom = custom_key(&add(
        ApiProvider::Custom,
        ProviderAuth::custom_endpoint(
            &format!("{base}/custom"),
            CustomProtocol::OpenAiChatCompletions,
            Some("synthetic-custom"),
            &[],
            CustomModelPolicy::Discover,
            CustomSampling::default(),
            1_024,
        )
        .unwrap(),
    ));
    before
        .upsert_codex_oauth_account(
            "Codex".into(),
            crate::orchestrator::identity::codex_auth_json(
                "acct-reopen",
                "reopen@example.test",
                "synthetic-refresh",
            ),
            None,
            &SignInTarget::NewOrMatching,
        )
        .unwrap();
    let providers = [
        ("typesafe", "jev-next"),
        ("codex", "codex-model"),
        ("actual", "relay-model"),
        (custom.as_str(), "custom-model"),
    ];
    before.store_settings_unchecked_for_test(UpdateSettings {
        enabled_providers: Some(providers.iter().map(|(key, _)| key.to_string()).collect()),
        ..Default::default()
    });

    custody.set_unavailable(Some("the person declined"));
    let store = SealedFileStore::open(&home, custody.clone(), DEFAULT_DEADLINE);
    assert_ne!(store.state(), StoreState::Ready);
    assert!(STORE.set(Arc::new(store)).is_ok());
    let asked = custody.loads();

    let orch = builder_at(&home, &root.path().join("after"))
        .await
        .catalog_rediscovery(true)
        .subscriptions(Arc::new(RenewingCodex::default()))
        .managed_tools(cairn_models::managed::testing::tools_planted(
            &root.path().join("tools"),
            "exit 1",
            CODEX_LISTING,
        ))
        .build();
    orch.catalog_discovery.set_timing_for_test(DiscoveryTiming {
        limit: Duration::from_secs(20),
        listing: vec![Duration::from_millis(50)],
        partial: vec![Duration::from_secs(600)],
    });
    for (provider, _) in providers {
        let mut known = crate::backends::typesafe::jev("known-model", "Known", None, false);
        known.serving_account_ids = vec![relay.clone()];
        orch.model_catalog.write().unwrap().insert(
            provider.to_string(),
            ProviderModelCatalog {
                backend: provider.to_string(),
                models: vec![known],
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            },
        );
    }
    let listed = |provider: &str| {
        let entry = orch
            .get_model_catalog()
            .into_iter()
            .find(|entry| entry.backend == provider)
            .unwrap();
        let ids: Vec<String> = entry.models.into_iter().map(|model| model.id).collect();
        (ids, entry.error)
    };
    let locked = |provider: &str| {
        let (ids, error) = listed(provider);
        assert!(ids.contains(&"known-model".into()), "{provider}: {ids:?}");
        error.is_some_and(|error| {
            error.contains("Secret store unavailable") && error.contains("the person declined")
        })
    };
    let eventually = |what: &'static str, done: &dyn Fn() -> bool| {
        let deadline = std::time::Instant::now() + LIMIT;
        while !done() {
            assert!(std::time::Instant::now() < deadline, "never saw {what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    };

    orch.spawn_process_sweep();
    reaches(&orch, ProviderReadiness::Accounts).await;
    cairn_platform::runtime_regions::hand_off_and_block(|| {
        eventually("every provider report the locked store", &|| {
            providers.iter().all(|(provider, _)| locked(provider))
        });
        eventually("timers repeat the discoveries that can pass", &|| {
            ["typesafe", "codex", "actual"]
                .iter()
                .all(|provider| orch.catalog_discovery.misses_for_test(provider) >= 4)
        });
    });
    assert_eq!(custody.loads(), asked, "startup and timers asked nobody");

    for (provider, _) in providers {
        orch.rediscover_provider_models(provider).await.unwrap();
        assert!(locked(provider), "{provider}: {:?}", listed(provider));
    }
    assert!(listed("actual").0.contains(&"local-model".into()));
    assert_eq!(custody.loads(), asked, "a refresh asked nobody");

    custody.set_unavailable(None);
    try_again(&orch);
    reaches(&orch, ProviderReadiness::Logins).await;
    cairn_platform::runtime_regions::hand_off_and_block(|| {
        eventually("every provider list its models again", &|| {
            providers.iter().all(|(provider, fresh)| {
                let (ids, error) = listed(provider);
                error.is_none()
                    && ids.contains(&fresh.to_string())
                    && !ids.contains(&"known-model".into())
            })
        });
    });
    assert_eq!(custody.loads(), asked + 1, "only Try again asked");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_mac_waits_for_an_isolated_agy_accounts_sealed_password() {
    use std::os::unix::fs::DirBuilderExt;

    use cairn_common::identity::PrincipalRef;
    use cairn_models::interface::session::SessionError;
    use cairn_secret_store::{Family, Locator, Provenance, Scope, SlotKind, SlotValue, SlotWrite};

    use crate::backends::agy::unlock_for_session;
    use crate::credentials::CredentialAccess;

    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let uuid = uuid::Uuid::new_v4();
    let id = format!("acc_{uuid}");
    let orch = started_closed(custody.clone(), root.path(), || {
        let owner = format!("agy-keychain/{id}");
        SealedFileStore::open(root.path().join("home"), custody.clone(), DEFAULT_DEADLINE)
            .put(
                SlotWrite {
                    locator: Locator::new(Family::Account, Scope::Workspace, &owner, "password")
                        .unwrap(),
                    kind: SlotKind::Secret,
                    label: "fixture".into(),
                    provenance: Provenance {
                        requester: None,
                        supplier: None,
                        supplier_appearance: None,
                        writer: PrincipalRef::Machine {
                            device_id: "fixture".into(),
                        },
                        supplied_at: 0,
                        via: cairn_secret_store::Via::Minted,
                    },
                    audience: None,
                    value: SlotValue::single(
                        "password",
                        zeroize::Zeroizing::new("fixture-agy-container-3Kp9".into()),
                    ),
                },
                &[],
            )
            .unwrap();
        custody.set_unavailable(Some("the keychain is locked"));
    })
    .await;
    custody.set_unavailable(None);
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(cairn_common::paths::agy_profile_home(uuid).join("Library/Keychains"))
        .unwrap();
    orch.edit_provider_metadata(|metadata| {
        metadata.register_agy_profile(id.clone(), "owner@example.test", None, 1)?;
        Ok(((), true))
    })
    .unwrap();
    let waits = || {
        let (orch, id) = (orch.clone(), id.clone());
        async move {
            tokio::task::spawn_blocking(move || orch.sign_ins_unavailable("agy", Some(&id)))
                .await
                .unwrap()
                .is_some()
        }
    };
    let unlock = |access| {
        let id = id.clone();
        async move {
            tokio::task::spawn_blocking(move || unlock_for_session(&id, access))
                .await
                .unwrap()
        }
    };

    let sealed = cfg!(target_os = "macos");
    let asked = custody.loads();
    assert_eq!(waits().await, sealed);
    let automatic = unlock(CredentialAccess::NoPrompt).await;
    if sealed {
        assert!(
            matches!(automatic, Err(SessionError::LoginUnavailable(_))),
            "{automatic:?}"
        );
    } else {
        assert_eq!(automatic, Ok(()));
    }
    assert_eq!(custody.loads(), asked, "nobody was asked for the key");

    let allowed = unlock(CredentialAccess::PromptAllowed).await;
    assert_eq!(custody.loads(), asked + usize::from(sealed));
    if sealed {
        assert!(
            matches!(allowed, Err(SessionError::ProviderRefused { .. })),
            "the password opens, and this home has no container for it: {allowed:?}"
        );
    } else {
        assert_eq!(allowed, Ok(()));
    }
    assert!(!waits().await);
}
