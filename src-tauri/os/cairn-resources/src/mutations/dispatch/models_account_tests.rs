use super::issue_mutation_tests::{change_item, seed_running_node};
use super::*;
use crate::test_support::{seeded_orchestrator, seeded_orchestrator_with};
use cairn_common::authorization::{
    AuthorityConstraint, AuthorityConstraintSet, AuthorityLifetimeKind, AuthorityMutation,
    AuthorityProvenance, AuthorityRequest,
};
use cairn_common::identity::PrincipalRef;
use cairn_core::authorization::{issue_grant, normalize, resolve_actor, GrantIssue, WORKSPACE_ID};
use cairn_core::internal::orchestrator::models::testing::{
    API_KEY_SECRET, CUSTOM_KEY_SECRET, HEADER_SECRET, OAUTH_SECRET,
};
use cairn_models::accounts::{ApiProvider, ProviderAuth, RoutedProvider};
use cairn_models::subscription::testing::{TempHomes, SIGNED_IN_EMAIL, SIGN_IN_VERIFIER};
use serde_json::{json, Value};
use std::sync::Arc;

const SCOPE: &str = "workspace/default/settings/accounts:write";
const CODE_SECRET: &str = "pasted-code-secret#scripted-state";
const BAD_CODE_SECRET: &str = "pasted-code-secret-without-state";

struct Fixture {
    orch: Orchestrator,
    run_id: String,
    node: String,
}

async fn fixture() -> Fixture {
    let homes = TempHomes::new(tempfile::tempdir().unwrap().keep());
    let orch = seeded_orchestrator_with(Arc::new(homes.clone())).await;
    fixture_on(orch).await
}

async fn fixture_on(orch: Orchestrator) -> Fixture {
    let (number, _job_id, run_id) = seed_running_node(&orch).await;
    Fixture {
        orch,
        run_id,
        node: format!("cairn://p/cairn/{number}/1/builder"),
    }
}

fn as_run(run_id: &str) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some(run_id.to_string()),
        tool: "change".to_string(),
        payload: json!({}),
        tool_use_id: None,
        origin: None,
    }
}

async fn act(
    f: &Fixture,
    target: &str,
    mode: ChangeMode,
    payload: Value,
) -> Result<String, String> {
    act_with(f, target, mode, payload, false).await
}

async fn act_with(
    f: &Fixture,
    target: &str,
    mode: ChangeMode,
    payload: Value,
    dry_run: bool,
) -> Result<String, String> {
    dispatch_resource_change(
        &f.orch,
        &as_run(&f.run_id),
        0,
        &change_item(target, mode, Some(payload)),
        dry_run,
    )
    .await
    .map(|change| change.summary)
    .map_err(|failure| failure.error)
}

async fn read(f: &Fixture, uri: &str) -> String {
    crate::read::read_cairn_resource(&f.orch, &as_run(&f.run_id), uri).await
}

async fn grant(
    f: &Fixture,
    request: &AuthorityRequest,
    lifetime: AuthorityLifetimeKind,
    constraints: Vec<AuthorityConstraint>,
) {
    let actor = resolve_actor(&f.orch, &as_run(&f.run_id))
        .await
        .expect("the seeded run resolves");
    let mut constraints = constraints;
    if lifetime == AuthorityLifetimeKind::Once {
        constraints.push(AuthorityConstraint::ExactAct {
            digest: request.bind_act().expect("a carded request names its act"),
        });
    }
    issue_grant(
        &f.orch.db.local,
        GrantIssue {
            request: request.clone(),
            principal: actor.principal.clone(),
            audience: actor.audience.clone(),
            lifetime,
            request_id: Some("perm-1".to_string()),
            turn_id: actor.context.turn_id.clone(),
            session_id: actor.context.session_id.clone(),
            expires_at: None,
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".to_string(),
                ..Default::default()
            },
            constraints: AuthorityConstraintSet::new(constraints),
        },
    )
    .await
    .expect("grant");
}

async fn grant_new_sign_ins(f: &Fixture, lifetime: AuthorityLifetimeKind) {
    let request = normalize::provider_sign_in(WORKSPACE_ID, RoutedProvider::Claude, None);
    grant(
        f,
        &request,
        lifetime,
        vec![AuthorityConstraint::MutationModes {
            modes: vec![AuthorityMutation::Create],
        }],
    )
    .await;
}

fn account_id(f: &Fixture, label: &str) -> String {
    f.orch
        .list_accounts(None)
        .unwrap()
        .into_iter()
        .find(|account| account.label == label)
        .unwrap_or_else(|| panic!("no account {label}"))
        .id
}

fn pending_account(f: &Fixture) -> String {
    f.orch
        .subscriptions()
        .pending_sign_ins()
        .into_iter()
        .find_map(|pending| pending.account_id)
        .expect("a pending sign-in with a row")
}

async fn journal(
    f: &Fixture,
) -> Vec<(
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
)> {
    f.orch
        .db
        .local
        .query_all(
            "SELECT kind, sign_in_ref, initiator_json, authorization_event_id, failure_kind \
             FROM account_credential_events ORDER BY rowid",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await
        .unwrap()
}

use cairn_core_base::storage::RowExt;

#[tokio::test(flavor = "multi_thread")]
async fn a_sign_in_start_without_a_grant_is_refused_naming_the_scope() {
    let f = fixture().await;
    let before = f.orch.list_accounts(None).unwrap().len();
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "claude"}),
    )
    .await
    .unwrap_err();
    assert!(f.orch.subscriptions().pending_sign_ins().is_empty());
    assert_eq!(
        f.orch.list_accounts(None).unwrap().len(),
        before,
        "nothing started"
    );
    assert!(journal(&f).await.is_empty(), "no start was recorded");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_granted_claude_sign_in_is_journaled_and_finished_with_a_pasted_code() {
    let f = fixture().await;
    grant_new_sign_ins(&f, AuthorityLifetimeKind::Standing).await;

    let started = act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "claude"}),
    )
    .await
    .unwrap();
    let id = pending_account(&f);
    assert!(
        started.contains(&TempHomes::open_url(RoutedProvider::Claude)),
        "{started}"
    );

    let rows = journal(&f).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "sign_in_started");
    let initiator: PrincipalRef = serde_json::from_str(rows[0].2.as_deref().unwrap()).unwrap();
    assert_eq!(
        initiator,
        PrincipalRef::Agent {
            node: f.node.clone(),
            run_id: Some(f.run_id.clone())
        }
    );
    let decision = rows[0].3.clone().expect("cites the decision row");
    let outcome = f
        .orch
        .db
        .local
        .query_opt_text(
            "SELECT outcome FROM authorization_events WHERE id = ?1",
            (decision,),
        )
        .await
        .unwrap();
    assert_eq!(outcome.as_deref(), Some("allowed_by_grant"));

    let account_uri = format!("cairn://models/accounts/{id}");
    act(
        &f,
        &account_uri,
        ChangeMode::Patch,
        json!({"action": "submit_code", "code": BAD_CODE_SECRET}),
    )
    .await
    .unwrap();
    act(
        &f,
        &account_uri,
        ChangeMode::Patch,
        json!({"action": "submit_code", "code": CODE_SECRET}),
    )
    .await
    .unwrap();
    assert!(f.orch.subscriptions().pending_sign_ins().is_empty());

    let page = read(&f, &account_uri).await;
    assert!(page.contains(&format!("started by {}", f.node)), "{page}");
    assert!(!page.contains(SIGNED_IN_EMAIL), "{page}");
    let rows = journal(&f).await;
    assert_eq!(
        rows.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(),
        ["sign_in_started", "sign_in_completed"]
    );
    assert!(rows[1].2.is_none(), "an end names no principal");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_once_grant_starts_exactly_one_sign_in() {
    let f = fixture().await;
    grant_new_sign_ins(&f, AuthorityLifetimeKind::Once).await;
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "claude"}),
    )
    .await
    .unwrap();
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "claude"}),
    )
    .await
    .unwrap_err();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_grant_minted_at_the_settings_door_authorizes_a_sign_in() {
    let f = fixture().await;
    let settings = normalize::workspace_settings_write(WORKSPACE_ID, "accounts").unwrap();
    grant(&f, &settings, AuthorityLifetimeKind::Standing, Vec::new()).await;
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "claude"}),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_drops_a_new_row_and_keeps_a_re_authenticated_one() {
    let f = fixture().await;
    grant_new_sign_ins(&f, AuthorityLifetimeKind::Standing).await;
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "claude"}),
    )
    .await
    .unwrap();
    let provisional = pending_account(&f);
    act(
        &f,
        &format!("cairn://models/accounts/{provisional}"),
        ChangeMode::Patch,
        json!({"action": "cancel_sign_in"}),
    )
    .await
    .unwrap();
    assert!(f
        .orch
        .list_accounts(None)
        .unwrap()
        .iter()
        .all(|account| account.id != provisional));

    let existing = account_id(&f, "Work Max");
    let reauth = normalize::provider_sign_in(WORKSPACE_ID, RoutedProvider::Claude, Some(&existing));
    grant(
        &f,
        &reauth,
        AuthorityLifetimeKind::Standing,
        vec![AuthorityConstraint::MutationModes {
            modes: vec![AuthorityMutation::Update],
        }],
    )
    .await;
    let account_uri = format!("cairn://models/accounts/{existing}");
    act(
        &f,
        &account_uri,
        ChangeMode::Patch,
        json!({"action": "sign_in"}),
    )
    .await
    .unwrap();
    act(
        &f,
        &account_uri,
        ChangeMode::Patch,
        json!({"action": "cancel_sign_in"}),
    )
    .await
    .unwrap();
    assert!(f
        .orch
        .list_accounts(None)
        .unwrap()
        .iter()
        .any(|account| account.id == existing));

    let kinds: Vec<String> = journal(&f).await.into_iter().map(|row| row.0).collect();
    assert_eq!(
        kinds,
        [
            "sign_in_started",
            "sign_in_cancelled",
            "sign_in_started",
            "sign_in_cancelled"
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_codex_sign_in_is_watched_on_the_provider_list() {
    let f = fixture().await;
    grant_new_sign_ins(&f, AuthorityLifetimeKind::Standing).await;
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "codex"}),
    )
    .await
    .unwrap();
}

fn watch_address(reply: &str) -> &str {
    reply
        .split_once("Read ")
        .and_then(|(_, rest)| rest.split_once(" for the result"))
        .map(|(address, _)| address)
        .unwrap_or_else(|| panic!("the reply names where to read the result: {reply}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_new_sign_in_is_explained_where_the_reply_said_to_look() {
    const OUTPUT: &str = "Login failed: code: maplefern (status code 403)";
    let homes = TempHomes::new(tempfile::tempdir().unwrap().keep());
    let f = fixture_on(seeded_orchestrator_with(Arc::new(homes.clone())).await).await;
    grant_new_sign_ins(&f, AuthorityLifetimeKind::Standing).await;
    for provider in ["claude", "codex"] {
        let before = f.orch.list_accounts(None).unwrap().len();
        let reply = act(
            &f,
            "cairn://models/accounts",
            ChangeMode::Append,
            json!({"provider": provider}),
        )
        .await
        .unwrap();
        assert!(!reply.contains("browser opened"), "{reply}");
        homes.fail_pending(&f.orch, OUTPUT);
        assert_eq!(
            f.orch.list_accounts(None).unwrap().len(),
            before,
            "the account is gone"
        );

        let page = read(&f, watch_address(&reply)).await;
        assert!(
            page.contains(
                "failed (provider rejected): \"The provider refused the sign-in: HTTP 403.\""
            ),
            "{page}"
        );
        assert!(page.contains(&f.node), "{page}");
        assert!(!page.contains("maplefern"), "{page}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_antigravity_failure_is_explained_after_its_account_is_cleaned_up() {
    let f = fixture().await;
    let id = "acc_00000000-0000-4000-8000-000000000000";
    let now = chrono::Utc::now().timestamp();
    f.orch
        .db
        .local
        .execute_batch(&format!(
            "INSERT INTO account_credential_events (id, sign_in_ref, provider, kind, occurred_at)
             VALUES ('a', 'ref-agy', 'agy', 'sign_in_started', {now});
             INSERT INTO account_credential_events
                 (id, sign_in_ref, provider, account_id, kind, failure_kind, failure_reason, occurred_at)
             VALUES ('b', 'ref-agy', 'agy', '{id}', 'sign_in_failed', 'other',
                 'Could not unlock the Antigravity Keychain (OSStatus -25293)', {now});"
        ))
        .await
        .unwrap();
    let started = |asks_for_code, open_url: Option<&str>| {
        super::models_accounts::started(
            RoutedProvider::Agy,
            None,
            asks_for_code,
            cairn_models::subscription::SignInStart::Pending {
                user_code: None,
                sign_in_ref: "ref-agy".into(),
                account_id: Some(id.into()),
                open_url: open_url.map(Into::into),
                warning: Some("commands can read this sign-in".into()),
            },
        )
    };
    let reply = started(false, None);
    assert!(reply.contains("has not opened a page yet"), "{reply}");
    let by_code = started(true, Some("https://accounts.example/link"));
    for part in [
        "https://accounts.example/link",
        "submit_code",
        "or why it failed",
        "commands can read this sign-in",
    ] {
        assert!(by_code.contains(part), "{part}: {by_code}");
    }
    let late = started(true, None);
    assert!(late.contains("link is not ready yet"), "{late}");
    assert!(!late.contains("browser on this machine"), "{late}");
    let failed = f.orch.recent_failed_sign_ins().await;
    assert_eq!(failed.as_ref().unwrap().len(), 1);
    use cairn_models::interface::{ModelScope, Models};
    assert!(
        !f.orch
            .catalog(&ModelScope::workspace())
            .unwrap()
            .installed()
            .any(|provider| provider.descriptor.key == "agy"),
        "the provider is not installed, and its failure is still readable"
    );
    let page = read(&f, watch_address(&reply)).await;
    assert!(page.contains("OSStatus -25293"), "{page}");
    let page = read(&f, &format!("cairn://models/accounts/{id}")).await;
    assert!(page.contains("OSStatus -25293"), "{page}");
    assert!(page.contains("not in the workspace"), "{page}");
    let unknown = read(&f, "cairn://models/accounts/acc_unknown").await;
    assert!(unknown.contains("No account `acc_unknown`"), "{unknown}");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_surface_names_the_providers_a_sign_in_accepts() {
    use cairn_common::contract::SIGN_IN_PROVIDERS;
    let named: Vec<_> = SIGN_IN_PROVIDERS
        .split(" | ")
        .map(|name| RoutedProvider::for_backend(name).expect(name))
        .collect();
    assert_eq!(
        named,
        [
            RoutedProvider::Claude,
            RoutedProvider::Codex,
            RoutedProvider::Agy
        ]
    );
    let f = fixture().await;
    for uri in [
        "cairn://models/accounts",
        "cairn://help?kind=models-accounts",
    ] {
        let page = read(&f, uri).await;
        assert!(page.contains(SIGN_IN_PROVIDERS), "{uri}: {page}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_writes_are_refused_with_the_door_that_fits() {
    let f = fixture().await;
    let key = account_id(&f, "Anthropic key");
    act(
        &f,
        &format!("cairn://models/accounts/{key}"),
        ChangeMode::Patch,
        json!({"action": "sign_in"}),
    )
    .await
    .unwrap_err();

    let profile = account_id(&f, "Work Max");
    act(
        &f,
        &format!("cairn://models/accounts/{profile}"),
        ChangeMode::Patch,
        json!({"action": "submit_code", "code": CODE_SECRET}),
    )
    .await
    .unwrap_err();

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "openrouter"}),
    )
    .await
    .unwrap_err();

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "refresh_usage", "provider": "ollama"}),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_build_without_subscription_support_says_so_and_journals_the_end() {
    let f = fixture_on(seeded_orchestrator().await).await;
    grant_new_sign_ins(&f, AuthorityLifetimeKind::Standing).await;
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Append,
        json!({"provider": "claude"}),
    )
    .await
    .unwrap_err();
    let rows = journal(&f).await;
    assert_eq!(
        rows.iter()
            .map(|row| (row.0.as_str(), row.4.as_deref()))
            .collect::<Vec<_>>(),
        [("sign_in_started", None), ("sign_in_failed", Some("other"))]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_sign_in_start_crosses_the_accounts_boundary() {
    use cairn_core::authorization::prepare::{prepare_batch, Prepared};
    let f = fixture().await;
    let profile = account_id(&f, "Work Max");
    let account_uri = format!("cairn://models/accounts/{profile}");
    let crossings = |payload: Value, target: &str, mode: ChangeMode| {
        let item = change_item(target, mode, Some(payload));
        let f = &f;
        async move { prepare_batch(&f.orch, &as_run(&f.run_id), &[item], &[]).await }
    };

    for (target, mode, payload) in [
        (
            "cairn://models/accounts",
            ChangeMode::Append,
            json!({"provider": "claude"}),
        ),
        (
            account_uri.as_str(),
            ChangeMode::Patch,
            json!({"action": "sign_in"}),
        ),
    ] {
        let prepared = crossings(payload, target, mode).await;
        assert_eq!(prepared.len(), 1, "{prepared:?}");
        match &prepared[0].1 {
            Prepared::Authority(request) => assert_eq!(request.scope.shorthand(), SCOPE),
            other => panic!("expected the boundary, got {other:?}"),
        }
    }
    for (target, mode, payload) in [
        (
            "cairn://models/accounts",
            ChangeMode::Patch,
            json!({"action": "refresh_usage", "provider": "claude"}),
        ),
        (
            account_uri.as_str(),
            ChangeMode::Patch,
            json!({"action": "refresh_usage"}),
        ),
        (
            account_uri.as_str(),
            ChangeMode::Patch,
            json!({"action": "submit_code", "code": CODE_SECRET}),
        ),
        (
            account_uri.as_str(),
            ChangeMode::Patch,
            json!({"action": "cancel_sign_in"}),
        ),
    ] {
        let prepared = crossings(payload.clone(), target, mode).await;
        assert!(prepared.is_empty(), "{payload} crossed: {prepared:?}");
    }
    let malformed = crossings(
        json!({"provider": "gemini"}),
        "cairn://models/accounts",
        ChangeMode::Append,
    )
    .await;
    assert!(
        matches!(&malformed[..], [(_, Prepared::Invalid(error))] if error.contains("claude | codex")),
        "{malformed:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deny_run_is_refused_with_the_scope_named() {
    use cairn_core::internal::authorization::authority_prompt::{raise_authority, AuthorityGate};
    let f = fixture().await;
    let actor = resolve_actor(&f.orch, &as_run(&f.run_id)).await.unwrap();
    let request = normalize::provider_sign_in(WORKSPACE_ID, RoutedProvider::Claude, None);
    match raise_authority(
        &f.orch,
        &actor,
        cairn_core::models::Fence::Deny,
        &as_run(&f.run_id),
        "write",
        &request,
    )
    .await
    {
        AuthorityGate::Deny(message) => assert!(message.contains(SCOPE), "{message}"),
        _ => panic!("a Deny run is refused"),
    }
    assert!(f.orch.subscriptions().pending_sign_ins().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn no_account_action_or_read_reveals_a_secret() {
    let f = fixture().await;
    grant_new_sign_ins(&f, AuthorityLifetimeKind::Standing).await;
    let profile = account_id(&f, "Work Max");
    let reauth = normalize::provider_sign_in(WORKSPACE_ID, RoutedProvider::Claude, Some(&profile));
    grant(&f, &reauth, AuthorityLifetimeKind::Standing, Vec::new()).await;
    let profile_uri = format!("cairn://models/accounts/{profile}");

    let mut outputs = Vec::new();
    let mut record = |result: Result<String, String>| match result {
        Ok(text) | Err(text) => outputs.push(text),
    };
    for dry_run in [true, false] {
        for (target, mode, payload) in [
            (
                "cairn://models/accounts",
                ChangeMode::Append,
                json!({"provider": "claude"}),
            ),
            (
                "cairn://models/accounts",
                ChangeMode::Append,
                json!({"provider": "codex"}),
            ),
            (
                "cairn://models/accounts",
                ChangeMode::Patch,
                json!({"action": "refresh_usage", "provider": "claude"}),
            ),
            (
                profile_uri.as_str(),
                ChangeMode::Patch,
                json!({"action": "sign_in"}),
            ),
            (
                profile_uri.as_str(),
                ChangeMode::Patch,
                json!({"action": "submit_code", "code": BAD_CODE_SECRET}),
            ),
            (
                profile_uri.as_str(),
                ChangeMode::Patch,
                json!({"action": "submit_code", "code": CODE_SECRET}),
            ),
            (
                profile_uri.as_str(),
                ChangeMode::Patch,
                json!({"action": "refresh_usage"}),
            ),
            (
                profile_uri.as_str(),
                ChangeMode::Patch,
                json!({"action": "cancel_sign_in"}),
            ),
        ] {
            record(act_with(&f, target, mode, payload, dry_run).await);
        }
    }
    let mut uris = vec![
        "cairn://models/accounts".to_string(),
        "cairn://models/accounts?provider=codex".to_string(),
        "cairn://models/usage".to_string(),
    ];
    uris.extend(
        f.orch
            .list_accounts(None)
            .unwrap()
            .into_iter()
            .map(|account| format!("cairn://models/accounts/{}", account.id)),
    );
    for uri in uris {
        outputs.push(read(&f, &uri).await);
    }

    let refs: Vec<String> = journal(&f).await.into_iter().map(|row| row.1).collect();
    assert!(!refs.is_empty(), "sign-ins ran");
    let mut secrets = vec![
        API_KEY_SECRET.to_string(),
        OAUTH_SECRET.to_string(),
        HEADER_SECRET.to_string(),
        CUSTOM_KEY_SECRET.to_string(),
        SIGN_IN_VERIFIER.to_string(),
        CODE_SECRET.to_string(),
        BAD_CODE_SECRET.to_string(),
    ];
    secrets.extend(refs);
    for output in &outputs {
        for secret in &secrets {
            assert!(
                !output.contains(secret.as_str()),
                "reveals {secret}:\n{output}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn no_prompt_grant_or_listing_holds_an_unsalted_act_digest() {
    use cairn_common::authorization::AuthorityReason;
    use cairn_core::authorization::authorize;
    use cairn_core::internal::authorization::authority_prompt::{
        parse_authority_detail, AuthorityPromptDetail,
    };
    const DUMMY_KEY: &str = "sk-ant-dummy-6010-0123456789abcdef0123456789";

    let f = fixture().await;
    let actor = resolve_actor(&f.orch, &as_run(&f.run_id)).await.unwrap();
    let value =
        json!({"edits": [{"label": "Dummy key", "provider": "anthropic", "api_key": DUMMY_KEY}]});
    let request =
        normalize::workspace_settings_section_write(WORKSPACE_ID, "accounts", &value).unwrap();
    let unsalted = request.facts.act.as_ref().unwrap().unsalted_hex();

    let prompt_row = serde_json::to_value(AuthorityPromptDetail::new(
        "write",
        &request,
        AuthorityReason::WorkspaceSettingsCapability,
        actor.principal.clone(),
        actor.audience.clone(),
        as_run(&f.run_id),
    ))
    .unwrap()
    .to_string();
    let stored = parse_authority_detail(&prompt_row).expect("an authority prompt");
    let grant = issue_grant(
        &f.orch.db.local,
        GrantIssue {
            request: stored.authority.clone(),
            principal: stored.principal.clone(),
            audience: stored.audience.clone(),
            lifetime: AuthorityLifetimeKind::Once,
            request_id: Some("perm-6010".to_string()),
            turn_id: actor.context.turn_id.clone(),
            session_id: actor.context.session_id.clone(),
            expires_at: None,
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".to_string(),
                ..Default::default()
            },
            constraints: AuthorityConstraintSet::for_approval(
                &stored.authority,
                stored.act.as_ref(),
                AuthorityLifetimeKind::Once,
            )
            .unwrap(),
        },
    )
    .await
    .unwrap();

    let mut stored_text = f
        .orch
        .db
        .local
        .query_all(
            "SELECT scope_json || constraints_json || principal_json || provenance_json \
             FROM authority_grants",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(stored_text.len(), 1);
    assert!(stored_text[0].contains("\"salt\""), "{}", stored_text[0]);
    stored_text.push(prompt_row);
    stored_text.push(crate::grants::read_grants(&f.orch.db.local).await.unwrap());
    let page = crate::grants::read_grant(&f.orch.db.local, &grant.id)
        .await
        .unwrap();
    assert!(
        page.contains("exactly the approved act sha256:v2:"),
        "{page}"
    );
    stored_text.push(page);
    for text in &stored_text {
        assert!(
            !text.contains(&unsalted),
            "holds the unsalted digest:\n{text}"
        );
        assert!(!text.contains(DUMMY_KEY), "holds the key:\n{text}");
    }

    let other = normalize::workspace_settings_section_write(
        WORKSPACE_ID,
        "accounts",
        &json!({"edits": [{"label": "Dummy key", "provider": "anthropic", "api_key": "sk-other"}]}),
    )
    .unwrap();
    assert!(!authorize(&actor, &other).await.unwrap().is_allowed());
    assert!(authorize(&actor, &request).await.unwrap().is_allowed());
}

fn chatgpt_auth(plan_type: &str) -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    let jwt = |claims: Value| format!("h.{}.s", URL_SAFE_NO_PAD.encode(claims.to_string()));
    json!({
        "tokens": {
            "id_token": jwt(json!({"https://api.openai.com/auth": {"chatgpt_plan_type": plan_type}})),
            "access_token": jwt(json!({"https://api.openai.com/auth": {"chatgpt_account_id": "chatgpt-pro"}})),
        }
    })
    .to_string()
}

#[tokio::test]
async fn set_plan_settles_an_ambiguous_plan_and_its_periods_follow() {
    let f = fixture().await;
    let pro = f
        .orch
        .upsert_codex_oauth_account(
            "Pro seat".into(),
            chatgpt_auth("pro"),
            None,
            &cairn_models::subscription::SignInTarget::New,
        )
        .unwrap()
        .id;

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "set_plan", "account": pro, "plan": "plus"}),
    )
    .await
    .unwrap_err();

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "set_plan", "account": pro, "plan": "pro_500"}),
    )
    .await
    .unwrap();

    let periods: Vec<_> = cairn_analytics::subscriptions::plan_periods(&f.orch.db.local)
        .await
        .unwrap()
        .into_iter()
        .filter(|period| period.account_id == pro)
        .map(|period| (period.plan_key, period.ended_at.is_some()))
        .collect();
    assert_eq!(
        periods,
        [(None, true), (Some("pro_500".to_string()), false)]
    );

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "set_plan", "account": pro, "plan": null}),
    )
    .await
    .unwrap();

    let key = account_id(&f, "Anthropic key");
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "set_plan", "account": key, "plan": "pro_500"}),
    )
    .await
    .unwrap_err();

    f.orch.remove_account(&pro).unwrap();
    let open = cairn_analytics::subscriptions::plan_periods(&f.orch.db.local)
        .await
        .unwrap()
        .into_iter()
        .filter(|period| period.account_id == pro && period.ended_at.is_none())
        .count();
    assert_eq!(open, 0);
}

fn chatgpt_seat(chatgpt_account_id: &str) -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    let jwt = |claims: Value| format!("h.{}.s", URL_SAFE_NO_PAD.encode(claims.to_string()));
    json!({
        "tokens": {
            "id_token": jwt(json!({"https://api.openai.com/auth": {"chatgpt_plan_type": "plus"}})),
            "access_token": jwt(json!({"https://api.openai.com/auth": {"chatgpt_account_id": chatgpt_account_id}})),
        }
    })
    .to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn use_reset_spends_from_the_named_codex_account_only() {
    use cairn_models::types::usage::{
        ProviderUsageResetCredits, ProviderUsageScope, ProviderUsageSnapshot, ProviderUsageWindow,
    };
    let homes = TempHomes::new(tempfile::tempdir().unwrap().keep());
    let now = chrono::Utc::now().timestamp();
    homes.script_usage(
        ProviderUsageSnapshot {
            backend: "codex".into(),
            source: "codex_rate_limits".into(),
            captured_at: now,
            windows: vec![ProviderUsageWindow {
                id: "secondary".into(),
                label: "Weekly".into(),
                scope: ProviderUsageScope::Weekly,
                scope_target: None,
                used_percent: 0.0,
                remaining_percent: 100.0,
                resets_at: Some(now + 86_400),
                reset_at_text: None,
                window_duration_mins: Some(10_080),
            }],
            reset_credits: Some(ProviderUsageResetCredits {
                available_count: 0,
                credits: Vec::new(),
            }),
            ..Default::default()
        },
        None,
    );
    homes.script_reset("reset");
    let f = fixture_on(seeded_orchestrator_with(Arc::new(homes.clone())).await).await;
    let seat = |label: &str, chatgpt: &str| {
        f.orch
            .add_account(
                ApiProvider::OpenAI,
                label.into(),
                ProviderAuth::OAuthToken {
                    value: chatgpt_seat(chatgpt),
                },
                None,
            )
            .unwrap()
            .id
    };
    let first = seat("First seat", "chatgpt-first");
    let second = seat("Second seat", "chatgpt-second");
    grant(
        &f,
        &normalize::usage_reset_spend(RoutedProvider::Codex, &second),
        AuthorityLifetimeKind::Standing,
        vec![],
    )
    .await;

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "use_reset", "provider": "codex", "account": second}),
    )
    .await
    .unwrap();
    assert_eq!(homes.resets_spent(), vec![second.clone()]);

    let pool = f.orch.provider_usage_pool("codex", None);
    let held = |id: &str| {
        pool.accounts
            .iter()
            .find(|account| account.account_id == id)
            .expect("account in the pool")
            .reset_credits
            .clone()
    };
    assert_eq!(held(&second).map(|resets| resets.available_count), Some(0));
    assert_eq!(held(&first), None);

    act_with(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "use_reset", "provider": "codex", "account": first}),
        true,
    )
    .await
    .unwrap();
    assert_eq!(homes.resets_spent().len(), 1);

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "use_reset", "provider": "claude", "account": first}),
    )
    .await
    .unwrap_err();

    let key = account_id(&f, "Anthropic key");
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        json!({"action": "use_reset", "provider": "codex", "account": key}),
    )
    .await
    .unwrap_err();
    assert_eq!(homes.resets_spent().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_spends_a_usage_reset_only_with_the_operators_approval() {
    use cairn_core::authorization::prepare::{prepare_batch, Prepared};
    let homes = TempHomes::new(tempfile::tempdir().unwrap().keep());
    homes.script_reset("reset");
    let f = fixture_on(seeded_orchestrator_with(Arc::new(homes.clone())).await).await;
    let seat = |label: &str, auth: String| {
        f.orch
            .upsert_codex_oauth_account(
                label.into(),
                auth,
                None,
                &cairn_models::subscription::SignInTarget::New,
            )
            .unwrap()
            .id
    };
    let first = seat("First seat", chatgpt_seat("chatgpt-first"));
    let second = seat("Pro seat", chatgpt_auth("pro"));
    let use_reset =
        |account: &str| json!({"action": "use_reset", "provider": "codex", "account": account});
    let scope = |account: &str| format!("account/codex/{account}:write");
    let crossings = |payload: Value, target: &str| {
        let item = change_item(target, ChangeMode::Patch, Some(payload));
        let f = &f;
        async move { prepare_batch(&f.orch, &as_run(&f.run_id), &[item], &[]).await }
    };

    let prepared = crossings(use_reset(&second), "cairn://models/accounts").await;
    let request = match &prepared[..] {
        [(_, Prepared::Authority(request))] => request.clone(),
        other => panic!("expected the account's boundary, got {other:?}"),
    };
    assert_eq!(request.scope.shorthand(), scope(&second));
    assert!(
        request.summary.contains(&second) && request.summary.contains("cannot be refunded"),
        "{}",
        request.summary
    );

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        use_reset(&second),
    )
    .await
    .unwrap_err();
    assert!(homes.resets_spent().is_empty());

    grant(&f, &request, AuthorityLifetimeKind::Once, vec![]).await;
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        use_reset(&first),
    )
    .await
    .unwrap_err();
    assert!(homes.resets_spent().is_empty());

    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        use_reset(&second),
    )
    .await
    .unwrap();
    assert_eq!(homes.resets_spent(), vec![second.clone()]);
    act(
        &f,
        "cairn://models/accounts",
        ChangeMode::Patch,
        use_reset(&second),
    )
    .await
    .unwrap_err();
    assert_eq!(homes.resets_spent().len(), 1);

    for (target, payload) in [
        (
            "cairn://models/accounts".to_string(),
            json!({"action": "refresh_usage", "provider": "codex"}),
        ),
        (
            format!("cairn://models/accounts/{second}"),
            json!({"action": "refresh_usage"}),
        ),
        (
            "cairn://models/accounts".to_string(),
            json!({"action": "set_plan", "account": second, "plan": "pro_500"}),
        ),
    ] {
        let prepared = crossings(payload.clone(), &target).await;
        assert!(prepared.is_empty(), "{payload} crossed: {prepared:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_catalog_says_where_discovery_stands_and_refresh_runs_it() {
    use cairn_core::internal::orchestrator::catalog_discovery::DiscoveryTiming;
    use cairn_models::discovery::DiscoveryFailure;
    use std::sync::Mutex;

    const CATALOG: &str = "cairn://models/catalog";
    const PAGE: &str = "cairn://models/catalog?provider=openrouter";
    let mut orch = seeded_orchestrator().await;
    orch.store_settings_unchecked_for_test(cairn_core::models::UpdateSettings {
        enabled_providers: Some(vec!["openrouter".into()]),
        ..Default::default()
    });
    orch.catalog_rediscovery = true;
    let hour = vec![std::time::Duration::from_secs(3_600)];
    orch.catalog_discovery.set_timing_for_test(DiscoveryTiming {
        listing: hour.clone(),
        partial: hour,
        ..Default::default()
    });
    let (release, released) = std::sync::mpsc::channel();
    let released = Mutex::new(released);
    orch.catalog_discovery
        .stub_for_test(move |_, _| released.lock().unwrap().recv().unwrap());
    let f = fixture_on(orch).await;
    let refresh = || {
        act(
            &f,
            CATALOG,
            ChangeMode::Patch,
            json!({"action": "refresh", "provider": "openrouter"}),
        )
    };

    let (running, ()) = tokio::join!(refresh(), async {
        let mut page = String::new();
        for _ in 0..500 {
            page = read(&f, PAGE).await;
            if page.contains("Discovery: running now") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(page.contains("Discovery: running now"), "{page}");
        release
            .send((
                Vec::new(),
                Some(DiscoveryFailure::transient("connection refused")),
            ))
            .unwrap();
    });
    let failed = running.unwrap();
    assert!(
        failed.contains("connection refused") && failed.contains("retries it by itself"),
        "{failed}"
    );
    let page = read(&f, PAGE).await;
    assert!(page.contains("waiting to retry at"), "{page}");
    assert!(page.contains("action:\"refresh\""), "{page}");
    let listing = read(&f, &format!("{PAGE}&format=json")).await;
    assert!(listing.contains("\"retrying\""), "{listing}");

    release
        .send((Vec::new(), Some(DiscoveryFailure::settled("rejected key"))))
        .unwrap();
    let settled = refresh().await.unwrap();
    assert!(settled.contains("does not retry"), "{settled}");
    let page = read(&f, PAGE).await;
    assert!(
        page.contains("not retried until its cause is fixed"),
        "{page}"
    );

    release
        .send((cairn_models::types::catalog::claude_models(), None))
        .unwrap();
    let found = refresh().await.unwrap();
    assert!(found.starts_with("Discovered "), "{found}");
    assert!(!read(&f, PAGE).await.contains("Discovery:"));

    for payload in [
        json!({"action": "refresh"}),
        json!({"action": "refresh", "provider": "ollama"}),
        json!({"action": "stop", "provider": "openrouter"}),
    ] {
        act(&f, CATALOG, ChangeMode::Patch, payload)
            .await
            .unwrap_err();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_usage_refresh_may_prompt_only_when_no_agent_run_asked_for_it() {
    use cairn_models::accounts::CredentialAccess;
    let homes = TempHomes::new(tempfile::tempdir().unwrap().keep());
    let f = fixture_on(seeded_orchestrator_with(Arc::new(homes.clone())).await).await;
    let account = f
        .orch
        .add_account(
            ApiProvider::Anthropic,
            "Max".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap()
        .id;
    let by_agent = as_run(&f.run_id);
    let by_person = McpCallbackRequest {
        run_id: None,
        ..as_run(&f.run_id)
    };
    for request in [&by_agent, &by_person] {
        dispatch_resource_change(
            &f.orch,
            request,
            0,
            &change_item(
                &format!("cairn://models/accounts/{account}"),
                ChangeMode::Patch,
                Some(json!({"action": "refresh_usage"})),
            ),
            false,
        )
        .await
        .map_err(|failure| failure.error)
        .unwrap();
    }
    assert_eq!(
        homes.probed_with(),
        [CredentialAccess::NoPrompt, CredentialAccess::PromptAllowed]
    );
}
