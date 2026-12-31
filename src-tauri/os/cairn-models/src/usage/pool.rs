use cairn_credentials::ProviderMetadata;
use cairn_models_types::pool::{build_provider_pool, PoolAccountInput, ProviderPoolSnapshot};
use cairn_models_types::usage::ProviderUsageSnapshot;

use super::book::UsageBook;

pub fn provider_usage_pool(
    book: &UsageBook,
    store: Option<&ProviderMetadata>,
    backend: &str,
    project_id: Option<&str>,
    now: i64,
) -> ProviderPoolSnapshot {
    let snapshots = book.all();
    let shared = (backend != cairn_models_types::catalog::AGY_BACKEND_KEY)
        .then(|| snapshots.get(&(backend.to_string(), None)).cloned())
        .flatten();

    let Some(store) = store else {
        let inputs = shared
            .as_ref()
            .and_then(|snapshot| ambient_cli_input(backend, snapshot))
            .into_iter()
            .collect();
        return build_provider_pool(
            backend,
            inputs,
            shared.as_ref().and_then(|s| s.credits.clone()),
            shared.as_ref().and_then(|s| s.model_breakdown.clone()),
            shared.and_then(|s| s.unsupported_reason),
            now,
        );
    };

    let roster = store.pool_roster(backend, project_id);
    if roster.is_empty() {
        let inputs = shared
            .as_ref()
            .and_then(|snapshot| ambient_cli_input(backend, snapshot))
            .into_iter()
            .collect();
        return build_provider_pool(
            backend,
            inputs,
            shared.as_ref().and_then(|s| s.credits.clone()),
            shared.as_ref().and_then(|s| s.model_breakdown.clone()),
            shared.and_then(|s| s.unsupported_reason),
            now,
        );
    }
    let single_credential = roster.len() == 1;
    let mut inputs: Vec<PoolAccountInput> = Vec::with_capacity(roster.len());
    let mut credits = None;
    let mut model_breakdown = None;
    let mut unsupported_reason = None;

    for account in roster {
        let snapshot: Option<&ProviderUsageSnapshot> = snapshots
            .get(&(backend.to_string(), Some(account.id.clone())))
            .or(single_credential.then_some(shared.as_ref()).flatten());
        let health = account.health.as_ref();

        let (windows, windows_captured_at) = match snapshot {
            Some(snapshot) if !snapshot.windows.is_empty() => (
                snapshot.windows.clone(),
                Some(snapshot.captured_at).filter(|at| *at > 0),
            ),
            _ => match health {
                Some(health) if !health.windows.is_empty() => (
                    health.windows.clone(),
                    Some(health.captured_at).filter(|at| *at > 0),
                ),
                _ => (
                    Vec::new(),
                    snapshot.map(|s| s.captured_at).filter(|at| *at > 0),
                ),
            },
        };

        if credits.is_none() {
            credits = snapshot.and_then(|s| s.credits.clone());
        }
        if model_breakdown.is_none() {
            model_breakdown = snapshot.and_then(|s| s.model_breakdown.clone());
        }
        if unsupported_reason.is_none() {
            unsupported_reason = snapshot.and_then(|s| s.unsupported_reason.clone());
        }

        inputs.push(PoolAccountInput {
            account_id: account.id.clone(),
            label: account
                .email
                .clone()
                .filter(|email| !email.is_empty())
                .unwrap_or_else(|| account.label.clone()),
            source: snapshot.map(|s| s.source.clone()),
            windows,
            windows_captured_at,
            blocked_until: health.and_then(|health| health.blocked_until),
            held: account.hold(),
            error: snapshot.and_then(|s| s.error.clone()),
            error_kind: snapshot.and_then(|s| s.error_kind),
            reset_credits: snapshot.and_then(|s| s.reset_credits.clone()),
        });
    }

    build_provider_pool(
        backend,
        inputs,
        credits.or_else(|| shared.as_ref().and_then(|s| s.credits.clone())),
        model_breakdown.or_else(|| shared.as_ref().and_then(|s| s.model_breakdown.clone())),
        unsupported_reason.or_else(|| shared.as_ref().and_then(|s| s.unsupported_reason.clone())),
        now,
    )
}

fn ambient_cli_input(backend: &str, snapshot: &ProviderUsageSnapshot) -> Option<PoolAccountInput> {
    if snapshot.windows.is_empty() && snapshot.error.is_none() {
        return None;
    }
    let label = cairn_models_types::catalog::descriptor(backend)
        .map(|descriptor| descriptor.display_name.to_string())
        .unwrap_or_else(|| backend.to_string());
    Some(PoolAccountInput {
        account_id: backend.to_string(),
        label,
        source: Some(snapshot.source.clone()),
        windows: snapshot.windows.clone(),
        windows_captured_at: Some(snapshot.captured_at).filter(|at| *at > 0),
        blocked_until: None,
        held: None,
        error: snapshot.error.clone(),
        error_kind: snapshot.error_kind,
        reset_credits: snapshot.reset_credits.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_credentials::{
        AccountHold, AccountHoldKind, AccountSource, ApiProvider, CredentialStore, ProviderAccount,
        ProviderAccountHealth, ProviderAuth, SecretRef,
    };
    use cairn_models_types::pool::{ProviderPoolAccountState, ProviderPoolSegmentState};
    use cairn_models_types::usage::{ProviderUsageScope, ProviderUsageWindow};

    const NOW: i64 = 10_000;

    fn claude_account(id: &str, held: Option<AccountHold>) -> ProviderAccount<SecretRef> {
        ProviderAccount {
            id: id.to_string(),
            label: id.to_string(),
            api_provider: ApiProvider::Anthropic,
            source: AccountSource::Configured,
            auth: ProviderAuth::ClaudeProfile { oauth: None },
            project_id: None,
            sort_order: 0,
            created_at: 0,
            last_used_at: None,
            email: Some(format!("{id}@example.com")),
            plan: None,
            plan_choice: None,
            health: Some(ProviderAccountHealth {
                windows: vec![ProviderUsageWindow {
                    id: "session".to_string(),
                    label: "Session".to_string(),
                    scope: ProviderUsageScope::Session,
                    scope_target: None,
                    used_percent: 10.0,
                    remaining_percent: 90.0,
                    resets_at: Some(NOW + 3_600),
                    reset_at_text: None,
                    window_duration_mins: None,
                }],
                blocked_until: None,
                blocked_until_declared: false,
                held,
                captured_at: NOW - 60,
                windows_captured_at: Some(NOW - 60),
            }),
        }
    }

    #[test]
    fn a_hold_in_persisted_health_reaches_the_pool() {
        let hold = AccountHold {
            since: NOW - 30,
            kind: AccountHoldKind::TermsAcceptance,
            detail: "Please accept the updated Consumer Terms.".to_string(),
        };
        let store = ProviderMetadata::from(CredentialStore {
            user_id: "u".to_string(),
            accounts: vec![
                claude_account("open", None),
                claude_account("held", Some(hold.clone())),
            ],
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::from("/test-config-root"),
        });

        let pool = provider_usage_pool(&UsageBook::new(), Some(&store), "claude", None, NOW);

        let held = pool
            .accounts
            .iter()
            .find(|account| account.account_id == "held")
            .expect("held account is in the pool");
        assert_eq!(held.held, Some(hold));
        assert_eq!(held.state, ProviderPoolAccountState::Blocked);
        let session = &pool.families[0];
        let segment = session
            .segments
            .iter()
            .find(|segment| segment.account_id == "held")
            .unwrap();
        assert_eq!(segment.state, ProviderPoolSegmentState::Blocked);
        assert_eq!(session.remaining_percent, 90.0);
    }

    #[test]
    fn antigravity_legacy_snapshot_does_not_supply_pool_capacity() {
        let book = UsageBook::new();
        book.record(
            None,
            ProviderUsageSnapshot {
                backend: "agy".to_string(),
                source: "agy_usage".to_string(),
                captured_at: NOW - 5,
                windows: vec![
                    ProviderUsageWindow {
                        id: "gemini-5h".to_string(),
                        label: "5-hour".to_string(),
                        scope: ProviderUsageScope::RollingWindow,
                        scope_target: None,
                        used_percent: 4.0,
                        remaining_percent: 96.0,
                        resets_at: Some(NOW + 4 * 3600),
                        reset_at_text: None,
                        window_duration_mins: Some(300),
                    },
                    ProviderUsageWindow {
                        id: "gemini-weekly".to_string(),
                        label: "Week".to_string(),
                        scope: ProviderUsageScope::Weekly,
                        scope_target: None,
                        used_percent: 15.0,
                        remaining_percent: 85.0,
                        resets_at: Some(NOW + 5 * 86_400),
                        reset_at_text: None,
                        window_duration_mins: Some(7 * 24 * 60),
                    },
                ],
                ..Default::default()
            },
        );
        let store = ProviderMetadata::from(CredentialStore {
            user_id: "u".to_string(),
            accounts: Vec::new(),
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::from("/test-config-root"),
        });
        let pool = provider_usage_pool(&book, Some(&store), "agy", None, NOW);
        assert!(pool.accounts.is_empty());
        assert!(pool.families.is_empty());
        assert!(provider_usage_pool(&book, None, "agy", None, NOW)
            .accounts
            .is_empty());

        let mut store = store;
        store.accounts.push(ProviderAccount {
            api_provider: ApiProvider::Agy,
            auth: ProviderAuth::AgyProfile {
                host_id: cairn_credentials::crypto::get_machine_id(),
            },
            health: None,
            ..claude_account("dedicated", None)
        });
        let pool = provider_usage_pool(&book, Some(&store), "agy", None, NOW);
        assert_eq!(pool.accounts.len(), 1);
        assert_eq!(pool.accounts[0].account_id, "dedicated");
        assert!(pool.families.is_empty());
    }
}
