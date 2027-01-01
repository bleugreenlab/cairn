use cairn_core::credentials::{ApiProvider, ProviderAccount, ProviderAuth, RoutedProvider};
use cairn_core::internal::orchestrator::identity::testing::*;
use cairn_core::internal::orchestrator::Orchestrator;

async fn account_orchestrator() -> Orchestrator {
    cairn_core::security::secret_store::open_for_test();
    let orch = cairn_core::internal::orchestrator::models::testing::seeded_orchestrator().await;
    orch.add_account(
        ApiProvider::OpenRouter,
        "Existing".into(),
        ProviderAuth::ApiKey {
            value: "synthetic-existing".into(),
        },
        None,
    )
    .unwrap();
    orch
}

fn key_account(value: &str) -> ProviderAccount<String> {
    new_account(
        ApiProvider::OpenRouter,
        "Added".into(),
        ProviderAuth::ApiKey {
            value: value.into(),
        },
        None,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prompt_free_api_key_read_stays_on_the_selected_slot() {
    let orch = account_orchestrator().await;
    let added = orch
        .add_account(
            ApiProvider::OpenRouter,
            "Another account".into(),
            ProviderAuth::ApiKey {
                value: "synthetic-another-account".into(),
            },
            None,
        )
        .unwrap();
    let metadata = orch.provider_metadata().unwrap().unwrap();
    let account = metadata
        .accounts
        .iter()
        .find(|account| account.id == added.id)
        .unwrap();
    let ProviderAuth::ApiKey { value: slot } = &account.auth else {
        panic!("expected an API key slot");
    };
    let result = resolve_provider_api_key_with_access(
        &orch,
        ApiProvider::OpenRouter,
        slot,
        "test launch",
        cairn_core::credentials::CredentialAccess::NoPrompt,
    )
    .unwrap();
    assert_eq!(result.expose(), "synthetic-another-account");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_account_write_is_judged_by_what_the_file_holds() {
    use std::os::unix::fs::PermissionsExt;

    // WHY: without write permission the rename fails; without read permission only the
    // directory sync after the rename does.
    for (mode, repaired, expected) in [
        (0o555, false, "unpublished"),
        (0o333, false, "unconfirmed"),
        (0o333, true, "published"),
    ] {
        let orch = account_orchestrator().await;
        let directory = orch.config_dir.clone();
        let permit = |mode| {
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        let added = seal_provider_account(&orch, key_account("synthetic-added"), None).unwrap();
        let id = added.account.id.clone();
        let result = publish_account_rows(
            &orch,
            |metadata| {
                append_account(metadata, added.account.clone());
                permit(mode);
                Ok(())
            },
            |metadata| {
                if repaired {
                    permit(0o700);
                }
                metadata.accounts.iter().any(|account| account.id == id)
            },
        );
        permit(0o700);
        let outcome = match result {
            Ok(()) => "published",
            Err(PublishFailure::Unpublished(_)) => "unpublished",
            Err(PublishFailure::Unconfirmed(_)) => "unconfirmed",
        };
        assert_eq!(outcome, expected, "mode {mode:o}");
        let visible = orch
            .provider_metadata()
            .unwrap()
            .unwrap()
            .accounts
            .iter()
            .any(|account| account.id == id);
        assert_eq!(visible, mode == 0o333, "mode {mode:o}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discarding_a_seal_deletes_only_a_slot_it_created() {
    let orch = account_orchestrator().await;
    let created = seal_provider_account(&orch, key_account("synthetic-first"), None).unwrap();
    let replacement = ProviderAccount {
        id: created.account.id.clone(),
        ..key_account("synthetic-second")
    };
    let replaced = seal_provider_account(&orch, replacement, Some(&created.account)).unwrap();
    let slot_ref = |sealed: &SealedAccount| sealed.slot_ref();
    assert_eq!(slot_ref(&created), slot_ref(&replaced));

    discard_sealed_account(&orch, &replaced).unwrap();
    assert!(account_slot(&orch, &created.account).unwrap().is_some());
    assert!(
        discard_sealed_account(&orch, &created).is_err(),
        "the slot moved past the version this seal wrote"
    );
    assert!(account_slot(&orch, &created.account).unwrap().is_some());

    let unused = seal_provider_account(&orch, key_account("synthetic-unused"), None).unwrap();
    discard_sealed_account(&orch, &unused).unwrap();
    assert!(account_slot(&orch, &unused.account).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_edit_holds_every_lease_and_lets_a_release_reconcile() {
    use cairn_models::subscription::ModelHost;

    let orch = account_orchestrator().await;
    let accounts = [
        (ApiProvider::OpenRouter, "acc_b".to_string()),
        (ApiProvider::Anthropic, "acc_a".to_string()),
    ];
    let _edit = account_edit_guard(&orch).unwrap();
    ModelHost::credentials_published(&orch);
    with_account_leases(&orch, &accounts, || {
        for (provider, id) in &accounts {
            let contended = cairn_core::credentials::lease::acquire_credential_lease(
                &orch.config_dir,
                &cairn_core::credentials::account_lease_scope(*provider, id),
                std::time::Duration::ZERO,
            );
            assert!(contended.is_err(), "{id} is not leased");
        }
        Ok::<_, String>(())
    })
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn costed_routing_judges_quota_blocks_at_the_callers_time() {
    let orch = cairn_core::internal::orchestrator::models::testing::seeded_orchestrator().await;
    let reset = chrono::Utc::now().timestamp() + 7 * 86400;
    for label in ["First", "Second"] {
        orch.add_account(
            ApiProvider::Anthropic,
            label.into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
    }
    let mut store = orch.provider_metadata().unwrap().unwrap();
    store
        .accounts
        .retain(|account| matches!(account.label.as_str(), "First" | "Second"));
    for account in &mut store.accounts {
        account.health = Some(cairn_core::credentials::ProviderAccountHealth {
            blocked_until: Some(reset),
            blocked_until_declared: true,
            ..Default::default()
        });
    }
    let routed = |now| {
        costed_routed_account(
            &orch,
            &store,
            RoutedProvider::Claude,
            None,
            None,
            None,
            Some("opus"),
            None,
            now,
        )
    };

    assert_eq!(routed(reset - 1), None);
    assert!(
        routed(reset).is_some(),
        "eligibility and ranking both see the block lifted"
    );
}
