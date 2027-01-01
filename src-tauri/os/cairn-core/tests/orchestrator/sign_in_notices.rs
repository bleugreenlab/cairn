use cairn_core::credentials::sign_in::CLAUDE_REFRESH_EXPIRES_AT_FIELD;
use cairn_core::credentials::{
    AccountHold, AccountHoldKind, AccountSource, ApiProvider, CredentialStore,
    CredentialStoreHandle, ProviderAccount, ProviderAuth, ProviderMetadata, SubscriptionMetadata,
};
use cairn_core::internal::orchestrator::sign_in_notices::{self, SignInExpiryNotices};
use cairn_core::notifications::Hold;

fn notice(account: &ProviderAccount, now: i64) -> Option<Hold> {
    sign_in_notices::notice(account, account.sign_in_expiry(), false, now)
}

const DAY: i64 = 24 * 60 * 60;

fn account(expires_at: Option<i64>) -> ProviderAccount {
    let mut oauth = serde_json::json!({"accessToken": "at", "refreshToken": "rt"});
    if let Some(at) = expires_at {
        oauth[CLAUDE_REFRESH_EXPIRES_AT_FIELD] = serde_json::json!(at * 1000);
    }
    ProviderAccount {
        id: "acc_d2db".into(),
        label: "Claude".into(),
        api_provider: ApiProvider::Anthropic,
        source: AccountSource::Configured,
        auth: ProviderAuth::ClaudeProfile {
            oauth: Some(oauth.to_string()),
        },
        project_id: None,
        sort_order: 0,
        created_at: 0,
        last_used_at: None,
        email: Some("bleugreenagain@gmail.com".into()),
        plan: None,
        plan_choice: None,
        health: None,
    }
}

#[test]
fn the_operator_hears_at_three_days_again_inside_the_last_day_and_at_the_lapse() {
    let deadline = 100 * DAY;
    let account = account(Some(deadline));
    assert!(notice(&account, deadline - 4 * DAY).is_none());

    let first = notice(&account, deadline - 2 * DAY).unwrap();
    assert_eq!(first.opened_at, deadline - 3 * DAY);
    assert!(
        first
            .reason
            .contains("Reconnect bleugreenagain@gmail.com (Claude) by"),
        "{}",
        first.reason
    );
    assert!(first.reason.contains("in 2 days"), "{}", first.reason);
    assert!(first.project_id.is_none(), "workspace-wide");
    assert_eq!(first.override_label, None, "a reconnect, not a button");

    let second = notice(&account, deadline - 5 * 60 * 60).unwrap();
    assert_ne!(
        second.id, first.id,
        "a dismissed first notice does not silence the second"
    );
    assert!(second.reason.contains("in 5 hours"), "{}", second.reason);

    let lapsed = notice(&account, deadline).unwrap();
    assert_ne!(lapsed.id, second.id);
    assert!(lapsed.reason.contains("expired at"), "{}", lapsed.reason);
    assert!(
        lapsed.reason.contains("Nothing is routed to it"),
        "{}",
        lapsed.reason
    );
}

#[test]
fn a_refused_sign_in_is_announced_whatever_its_deadline_says() {
    let mut refused = account(Some(1_000 * DAY));
    refused.health = Some(cairn_core::credentials::ProviderAccountHealth {
        held: Some(AccountHold {
            since: 50,
            kind: AccountHoldKind::SignInExpired,
            detail: "Refresh token expired".into(),
        }),
        ..Default::default()
    });
    let refusal = notice(&refused, 60).unwrap();
    assert!(
        refusal.reason.contains("Refresh token expired"),
        "{}",
        refusal.reason
    );
    assert_eq!(refusal.opened_at, 50);
    assert!(notice(&account(None), 60).is_none());
}

#[test]
fn a_change_is_reported_once() {
    let root = tempfile::tempdir().unwrap();
    let account = account(Some(10 * DAY));
    let expiry = account.sign_in_expiry().unwrap();
    let account = account
        .try_map_secrets(|_, _| {
            cairn_secret_store::SecretRef::parse("secret-store/sl_0123456789abcdef0123456789abcdef")
        })
        .unwrap();
    let mut metadata = ProviderMetadata::from(CredentialStore {
        user_id: "u".into(),
        accounts: vec![account],
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: root.path().to_path_buf(),
    });
    metadata.subscriptions.insert(
        "acc_d2db".into(),
        SubscriptionMetadata {
            sign_in_expiry: Some(expiry),
            ..Default::default()
        },
    );
    let store = CredentialStoreHandle::new(root.path().to_path_buf(), None);
    store
        .update_metadata(|| Ok(metadata), |_| Ok(((), true)))
        .unwrap();
    let notices = SignInExpiryNotices::new(store);
    assert!(!notices.changed(DAY), "nothing to announce yet");
    assert!(notices.changed(8 * DAY), "entered the window");
    assert!(!notices.changed(8 * DAY + 60));
    assert!(notices.changed(9 * DAY + 60), "inside the last day");
}
