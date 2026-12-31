use cairn_models_types::usage::{ProviderUsageScope, ProviderUsageWindow};

use super::*;
use crate::{
    AccountHold, AccountOverrides, AccountSource, ApiProvider, ProviderSlotVersion,
    SignInExpirySource, SubscriptionMetadata,
};

const NOW: i64 = 1_000;

fn slot(digit: char) -> SecretRef {
    SecretRef::parse(&format!(
        "{}sl_{}",
        SecretRef::PREFIX,
        digit.to_string().repeat(32)
    ))
    .unwrap()
}

fn account(
    id: &str,
    api_provider: ApiProvider,
    auth: ProviderAuth<SecretRef>,
) -> ProviderAccount<SecretRef> {
    ProviderAccount {
        id: id.into(),
        label: id.into(),
        api_provider,
        source: AccountSource::Configured,
        auth,
        project_id: None,
        sort_order: 0,
        created_at: 0,
        last_used_at: None,
        email: None,
        plan: None,
        plan_choice: None,
        health: None,
    }
}

fn claude(id: &str) -> ProviderAccount<SecretRef> {
    let oauth = Some(slot('a'));
    account(
        id,
        ApiProvider::Anthropic,
        ProviderAuth::ClaudeProfile { oauth },
    )
}

fn codex(id: &str) -> ProviderAccount<SecretRef> {
    let value = slot('a');
    account(id, ApiProvider::OpenAI, ProviderAuth::OAuthToken { value })
}

fn api_key(id: &str) -> ProviderAccount<SecretRef> {
    let value = slot('b');
    account(id, ApiProvider::Anthropic, ProviderAuth::ApiKey { value })
}

fn spent_until(
    mut account: ProviderAccount<SecretRef>,
    resets_at: i64,
) -> ProviderAccount<SecretRef> {
    account.health = Some(ProviderAccountHealth {
        windows: vec![ProviderUsageWindow {
            id: "five-hour".into(),
            label: "5h".into(),
            scope: ProviderUsageScope::Session,
            scope_target: None,
            used_percent: 100.0,
            remaining_percent: 0.0,
            resets_at: Some(resets_at),
            reset_at_text: None,
            window_duration_mins: Some(300),
        }],
        captured_at: NOW - 10,
        ..Default::default()
    });
    account
}

fn held(
    mut account: ProviderAccount<SecretRef>,
    kind: AccountHoldKind,
) -> ProviderAccount<SecretRef> {
    account.health = Some(ProviderAccountHealth {
        held: Some(AccountHold {
            since: NOW - 10,
            kind,
            detail: "refused".into(),
        }),
        captured_at: NOW - 10,
        ..Default::default()
    });
    account
}

fn metadata(accounts: Vec<ProviderAccount<SecretRef>>) -> ProviderMetadata {
    ProviderMetadata::from(CredentialStore {
        user_id: "synthetic".into(),
        accounts,
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: Default::default(),
    })
}

fn eligible(
    metadata: &ProviderMetadata,
    provider: RoutedProvider,
    project_id: Option<&str>,
    explicit_id: Option<&str>,
) -> Vec<String> {
    metadata
        .eligible_routed_accounts(provider, project_id, explicit_id, None, None, NOW)
        .into_iter()
        .map(|account| account.id.clone())
        .collect()
}

fn cause(
    metadata: &ProviderMetadata,
    provider: RoutedProvider,
    account_id: &str,
) -> Option<RejectionCause> {
    metadata
        .routed_account_diagnostics(provider, None, None, None, None, NOW)
        .into_iter()
        .find(|diagnostic| diagnostic.account_id == account_id)
        .unwrap()
        .cause
}

#[test]
fn a_lapse_recorded_in_metadata_passes_over_the_account() {
    let mut metadata = metadata(vec![claude("lapsed"), claude("next")]);
    for (id, expires_at) in [("lapsed", NOW - 1), ("next", NOW + 1)] {
        metadata.subscriptions.insert(
            id.into(),
            SubscriptionMetadata {
                sign_in_expiry: Some(SignInExpiry {
                    expires_at,
                    source: SignInExpirySource::Provider,
                }),
                ..Default::default()
            },
        );
    }
    let claude = RoutedProvider::Claude;

    assert_eq!(eligible(&metadata, claude, None, None), ["next"]);
    assert!(eligible(&metadata, claude, None, Some("lapsed")).is_empty());
    assert!(!metadata.routed_account_is_available(claude, None, "lapsed", None, NOW));
    assert_eq!(
        metadata.routed_availability(claude, None, Some("lapsed"), None, NOW),
        RoutedAvailability::Unknown
    );
    assert_eq!(
        cause(&metadata, claude, "lapsed"),
        Some(RejectionCause::SignedOut)
    );
    assert_eq!(cause(&metadata, claude, "next"), None);
}

#[test]
fn an_expired_hold_binds_only_the_slot_it_names() {
    let refused = |slot_ref| {
        Some(ProviderSlotVersion {
            slot_ref,
            generation: 1,
        })
    };
    let expired = AccountHoldKind::SignInExpired;
    for (kind, expired_slot, routes) in [
        (expired, refused(slot('a')), false),
        (expired, refused(slot('c')), true),
        (expired, None, false),
        (AccountHoldKind::Credits, refused(slot('c')), false),
    ] {
        for (provider, account) in [
            (RoutedProvider::Claude, claude("one")),
            (RoutedProvider::Codex, codex("one")),
        ] {
            let mut metadata = metadata(vec![held(account, kind)]);
            metadata.subscriptions.insert(
                "one".into(),
                SubscriptionMetadata {
                    expired_slot: expired_slot.clone(),
                    ..Default::default()
                },
            );
            let case = format!("{provider:?} {kind:?} {expired_slot:?}");
            assert_eq!(
                metadata.routed_account_is_available(provider, None, "one", None, NOW),
                routes,
                "{case}"
            );
            assert_eq!(
                metadata.routed_availability(provider, None, None, None, NOW),
                if routes {
                    RoutedAvailability::Now("one".into())
                } else {
                    RoutedAvailability::Unknown
                },
                "{case}"
            );
            assert_eq!(
                cause(&metadata, provider, "one"),
                (!routes).then_some(RejectionCause::Held),
                "{case}"
            );
        }
    }
}

#[test]
fn a_pin_and_a_project_scope_bound_the_candidates() {
    let claude_provider = RoutedProvider::Claude;
    let mut private = claude("private");
    private.project_id = Some("p".into());
    let mut metadata = metadata(vec![claude("shared"), private, api_key("key")]);

    assert_eq!(eligible(&metadata, claude_provider, None, None), ["shared"]);
    assert_eq!(
        eligible(&metadata, claude_provider, Some("p"), None),
        ["private", "shared"]
    );
    assert_eq!(
        eligible(&metadata, claude_provider, None, Some("key")),
        ["key"]
    );
    assert!(eligible(&metadata, claude_provider, None, Some("private")).is_empty());
    assert_eq!(
        cause(&metadata, claude_provider, "private"),
        Some(RejectionCause::OutOfScope)
    );
    assert_eq!(
        cause(&metadata, claude_provider, "key"),
        Some(RejectionCause::NotRoutable)
    );

    let fallback = |metadata: &ProviderMetadata| {
        metadata
            .eligible_routed_api_key_fallback(claude_provider, Some("p"), None, None, NOW)
            .map(|account| account.id.clone())
    };
    assert_eq!(fallback(&metadata).as_deref(), Some("key"));
    metadata.project_overrides.insert(
        "p".into(),
        AccountOverrides {
            anthropic_account_id: Some("shared".into()),
            ..Default::default()
        },
    );
    assert_eq!(
        eligible(&metadata, claude_provider, Some("p"), None),
        ["shared"]
    );
    assert_eq!(fallback(&metadata), None, "a pin never falls back to a key");
}

#[test]
fn spent_quota_answers_when_the_earliest_account_returns() {
    let codex_provider = RoutedProvider::Codex;
    let metadata = metadata(vec![
        spent_until(codex("later"), NOW + 500),
        spent_until(codex("sooner"), NOW + 200),
    ]);

    assert!(eligible(&metadata, codex_provider, None, None).is_empty());
    assert_eq!(
        cause(&metadata, codex_provider, "sooner"),
        Some(RejectionCause::NoHeadroom)
    );
    assert_eq!(
        metadata.routed_availability(codex_provider, None, None, None, NOW),
        RoutedAvailability::At(NOW + 200, "sooner".into())
    );
    assert_eq!(
        metadata.routed_availability_excluding(
            codex_provider,
            None,
            None,
            Some("sooner"),
            None,
            NOW
        ),
        RoutedAvailability::At(NOW + 500, "later".into())
    );
}

#[test]
fn an_antigravity_profile_is_local_under_its_old_and_marked_host_ids() {
    use crate::crypto::{get_machine_id, machine_marker};

    let here = get_machine_id();
    let marked = machine_marker(&here);
    assert_ne!(here, marked);
    for (host_id, local) in [
        (here, true),
        (marked, true),
        ("another-machine".into(), false),
        (machine_marker("another-machine"), false),
    ] {
        let metadata = metadata(vec![account(
            "acc_profile",
            ApiProvider::Agy,
            ProviderAuth::AgyProfile { host_id },
        )]);
        let profile = &metadata.accounts[0];
        assert_eq!(profile.signed_in_elsewhere(), !local);
        assert_eq!(
            profile.hold().map(|hold| hold.kind),
            (!local).then_some(AccountHoldKind::SignedInElsewhere)
        );
        assert_eq!(metadata.is_available(profile, None, NOW), local);
    }
}

#[test]
fn an_antigravity_profile_on_another_machine_is_no_candidate() {
    let host_id = "another-machine".into();
    let metadata = metadata(vec![account(
        "acc_elsewhere",
        ApiProvider::Agy,
        ProviderAuth::AgyProfile { host_id },
    )]);
    let agy = RoutedProvider::Agy;

    assert!(!metadata.has_routed_accounts(agy, None));
    assert!(eligible(&metadata, agy, None, Some("acc_elsewhere")).is_empty());
    assert_eq!(
        metadata.routed_availability(agy, None, None, None, NOW),
        RoutedAvailability::NoCandidates
    );
}
