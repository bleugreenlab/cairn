use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::json;

use crate::accounts::CredentialAccess;
use crate::codex::tokens::{
    refresh_session_tokens, CodexAuthState, CodexRefreshFailure, CodexRefreshFailureKind,
};
use crate::interface::session::ServerReply;
use crate::subscription::{ModelHost, Subscriptions};

pub const TOKEN_REQUEST_REFUSED: i32 = -32000;

const NO_TOKENS_HELD: &str =
    "No ChatGPT tokens are held for this session; connect a ChatGPT account";

fn refused(message: impl Into<String>) -> ServerReply {
    ServerReply::Error {
        code: TOKEN_REQUEST_REFUSED,
        message: message.into(),
    }
}

fn refuse(
    auth: Option<&Arc<Mutex<CodexAuthState>>>,
    branch: &str,
    account: Option<&str>,
    message: String,
) -> ServerReply {
    log::warn!(
        "Refused a Codex token request ({branch}) for Cairn account {}: {message}",
        account.unwrap_or("unknown")
    );
    if let Some(mut state) = auth.and_then(|auth| auth.lock().ok()) {
        state.set_token_refusal(Some(message.clone()));
    }
    refused(message)
}

pub fn token_request_reply(
    host: &dyn ModelHost,
    subscriptions: &dyn Subscriptions,
    auth: Option<&Arc<Mutex<CodexAuthState>>>,
    access: CredentialAccess,
) -> ServerReply {
    let Some(auth) = auth else {
        return refuse(None, "no tokens held", None, NO_TOKENS_HELD.to_string());
    };
    let account = auth
        .lock()
        .ok()
        .map(|state| state.cairn_account_id().to_string());
    match refresh_session_tokens(host, auth, |request| {
        subscriptions.refresh_codex(host, request, access)
    }) {
        Ok(login) => {
            log::info!(
                "Renewed Codex tokens for Cairn account {} (generation {})",
                account.as_deref().unwrap_or("unknown"),
                login.slot.generation
            );
            if let Ok(mut state) = auth.lock() {
                state.set_token_refusal(None);
            }
            ServerReply::Result(json!({
                "accessToken": login.access_token,
                "chatgptAccountId": login.chatgpt_account_id,
            }))
        }
        Err(failure) => refuse(
            Some(auth),
            &format!("renewal {}", failure.kind.as_str()),
            account.as_deref(),
            failure.operator_message(),
        ),
    }
}

pub const LAUNCH_RENEWAL_MARGIN_SECS: i64 = 30 * 60;

pub fn renew_for_launch(
    host: &dyn ModelHost,
    subscriptions: &dyn Subscriptions,
    auth: &Arc<Mutex<CodexAuthState>>,
    access: CredentialAccess,
) -> Result<(), CodexRefreshFailure> {
    let (expires_at, account) = {
        let state = auth
            .lock()
            .map_err(|_| CodexRefreshFailure::transient(None, "auth state lock poisoned"))?;
        (
            state.access_token_expires_at(),
            state.cairn_account_id().to_string(),
        )
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64);
    match expires_at {
        Some(expires_at) if expires_at - now <= LAUNCH_RENEWAL_MARGIN_SECS => {}
        _ => return Ok(()),
    }

    match refresh_session_tokens(host, auth, |request| {
        subscriptions.refresh_codex(host, request, access)
    }) {
        Ok(login) => {
            log::info!(
                "Renewed Codex tokens for Cairn account {account} (generation {}) before launch",
                login.slot.generation
            );
            Ok(())
        }
        Err(failure) => {
            let message = failure.operator_message();
            let refuses = match failure.kind {
                CodexRefreshFailureKind::Unrecoverable => true,
                CodexRefreshFailureKind::Unavailable => access == CredentialAccess::NoPrompt,
                CodexRefreshFailureKind::Busy | CodexRefreshFailureKind::Transient => false,
            };
            if refuses {
                log::warn!(
                    "Refused a Codex launch (renewal {}) for Cairn account {account}: {message}",
                    failure.kind.as_str()
                );
                Err(failure)
            } else {
                log::warn!(
                    "Launching Codex on its current tokens for Cairn account {account} (renewal {}): {message}",
                    failure.kind.as_str()
                );
                Ok(())
            }
        }
    }
}

pub fn standing_refusal_notice(auth: Option<&Arc<Mutex<CodexAuthState>>>) -> Option<String> {
    let refusal = auth?.lock().ok()?.token_refusal()?;
    Some(format!(
        "Cairn refused this Codex session's request for fresh ChatGPT tokens: {refusal}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    use cairn_platform::services::process::{ProcessSpawner, RealProcessSpawner};

    use std::collections::BTreeMap;

    use cairn_common::security::{BrokeredSecret, SecretId};

    use crate::accounts::{
        AccountInfo, AccountSecrets, AccountSource, ApiProvider, CredentialAccess, CredentialStore,
        CredentialStoreHandle, Expected, Locator, LoginError, Provenance, ProviderAccount,
        ProviderAuth, RoutedProvider, SecretRef, SlotMeta, SlotValue, StoreError, Unavailable,
    };
    use crate::codex::tokens::{CodexRefreshRequest, CodexSessionLogin};
    use crate::subscription::testing::{codex_slot, RenewingCodex};
    use crate::subscription::{SignInOutcome, SignInRecordError, SignInTarget};

    struct Host {
        store: CredentialStoreHandle,
        spawner: RealProcessSpawner,
        secrets: Mutex<Vec<String>>,
        account_secrets: Option<Arc<dyn AccountSecrets>>,
        _root: tempfile::TempDir,
    }

    impl ModelHost for Host {
        fn store(&self) -> &CredentialStoreHandle {
            &self.store
        }
        fn account_secrets(&self) -> Option<Arc<dyn AccountSecrets>> {
            self.account_secrets.clone()
        }
        fn process_spawner(&self) -> &dyn ProcessSpawner {
            &self.spawner
        }
        fn claude_path(&self) -> Result<String, String> {
            Err("no CLI in this test".into())
        }
        fn codex_path(&self) -> Result<String, String> {
            Err("no CLI in this test".into())
        }
        fn credentials_published(&self) {}
        fn register_secret(&self, _provider: &str, _key: &str, value: &str) {
            self.secrets.lock().unwrap().push(value.to_string());
        }
        fn is_managed_claude_account(&self, _id: &str, _project_id: Option<&str>) -> bool {
            false
        }
        fn add_claude_profile_account(
            &self,
            _project_id: Option<String>,
        ) -> Result<AccountInfo, String> {
            Err("not in this test".into())
        }
        fn remove_account(&self, _id: &str) {}
        fn record_claude_sign_in(
            &self,
            _id: &str,
            _email: Option<String>,
            _plan: Option<String>,
        ) -> Result<AccountInfo, String> {
            Err("not in this test".into())
        }
        fn record_codex_sign_in(
            &self,
            _auth_json: String,
            _project_id: Option<String>,
            _target: &SignInTarget,
        ) -> Result<AccountInfo, SignInRecordError> {
            Err(SignInRecordError::from("not in this test".to_string()))
        }
        fn sign_in_settled(
            &self,
            _sign_in_ref: &str,
            _provider: RoutedProvider,
            _outcome: SignInOutcome,
        ) {
        }
    }

    fn host() -> Host {
        let root = tempfile::tempdir().unwrap();
        Host {
            store: CredentialStoreHandle::new(root.path().to_path_buf(), None),
            spawner: RealProcessSpawner,
            secrets: Mutex::default(),
            account_secrets: None,
            _root: root,
        }
    }

    mod captured {
        use std::sync::{Mutex, Once};
        use std::thread::ThreadId;

        static LINES: Mutex<Vec<(ThreadId, log::Level, String)>> = Mutex::new(Vec::new());

        struct Capture;

        impl log::Log for Capture {
            fn enabled(&self, metadata: &log::Metadata) -> bool {
                metadata.level() <= log::Level::Info
            }
            fn log(&self, record: &log::Record) {
                if self.enabled(record.metadata()) {
                    LINES.lock().unwrap().push((
                        std::thread::current().id(),
                        record.level(),
                        record.args().to_string(),
                    ));
                }
            }
            fn flush(&self) {}
        }

        pub fn logged<R>(f: impl FnOnce() -> R) -> (R, Vec<(log::Level, String)>) {
            static INSTALL: Once = Once::new();
            INSTALL.call_once(|| {
                log::set_logger(&Capture)
                    .expect("the cairn-models test binary installs no other logger");
                log::set_max_level(log::LevelFilter::Info);
            });
            let me = std::thread::current().id();
            LINES.lock().unwrap().retain(|(thread, _, _)| *thread != me);
            let result = f();
            let lines = LINES
                .lock()
                .unwrap()
                .iter()
                .filter(|(thread, _, _)| *thread == me)
                .map(|(_, level, line)| (*level, line.clone()))
                .collect();
            (result, lines)
        }
    }

    const SESSION_SECRETS: [&str; 2] = ["id-1", "at-1"];

    fn assert_no_secrets(lines: &[(log::Level, String)]) {
        for (_, line) in lines {
            for secret in SESSION_SECRETS.iter().chain(["at-2", "id-2"].iter()) {
                assert!(!line.contains(secret), "{line} carries {secret}");
            }
        }
    }

    fn warnings(lines: &[(log::Level, String)]) -> Vec<&str> {
        lines
            .iter()
            .filter(|(level, _)| *level == log::Level::Warn)
            .map(|(_, line)| line.as_str())
            .collect()
    }

    fn login(slot: u8, generation: u64, access_token: &str) -> CodexSessionLogin {
        CodexSessionLogin {
            slot: codex_slot(slot, generation),
            id_token: "id-1".to_string(),
            access_token: access_token.to_string(),
            chatgpt_account_id: "chatgpt-1".to_string(),
        }
    }

    fn auth_holding(host: &Host, login: CodexSessionLogin) -> Arc<Mutex<CodexAuthState>> {
        Arc::new(Mutex::new(CodexAuthState::new(
            host,
            "acct-cairn".to_string(),
            login,
        )))
    }

    fn session_auth(host: &Host) -> Arc<Mutex<CodexAuthState>> {
        auth_holding(host, login(1, 1, "at-1"))
    }

    fn access_token(auth: &Arc<Mutex<CodexAuthState>>) -> String {
        auth.lock().unwrap().login().access_token.clone()
    }

    fn refusal(reply: &ServerReply) -> (i32, &str) {
        match reply {
            ServerReply::Error { code, message } => (*code, message),
            ServerReply::Result(_) => panic!("the request was answered with tokens"),
        }
    }

    #[test]
    fn a_token_request_is_answered_with_the_renewed_tokens() {
        let host = host();
        let auth = session_auth(&host);
        let authority = RenewingCodex::default();

        let reply = token_request_reply(
            &host,
            &authority,
            Some(&auth),
            CredentialAccess::PromptAllowed,
        );

        assert!(
            reply
                == ServerReply::Result(
                    json!({"accessToken": "at-2", "chatgptAccountId": "chatgpt-1"})
                ),
            "the reply carries the renewed access token and the account"
        );
        let asked = authority.asked();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].cairn_account_id, "acct-cairn");
        assert_eq!(asked[0].slot, codex_slot(1, 1));
        assert_eq!(access_token(&auth), "at-2");
        assert!(host
            .secrets
            .lock()
            .unwrap()
            .iter()
            .any(|secret| secret == "at-2"));
    }

    #[test]
    fn a_renewal_is_logged_with_its_account_and_generation() {
        let host = host();
        let auth = session_auth(&host);

        let (reply, lines) = captured::logged(|| {
            token_request_reply(
                &host,
                &RenewingCodex::default(),
                Some(&auth),
                CredentialAccess::PromptAllowed,
            )
        });

        assert!(matches!(reply, ServerReply::Result(_)));
        assert!(warnings(&lines).is_empty(), "{lines:?}");
        assert!(
            lines.iter().any(|(level, line)| *level == log::Level::Info
                && line.contains("Renewed Codex tokens")
                && line.contains("acct-cairn")
                && line.contains("generation 2")),
            "{lines:?}"
        );
        assert_no_secrets(&lines);
    }

    #[test]
    fn a_session_without_tokens_is_refused() {
        let host = host();
        let authority = RenewingCodex::default();

        let (reply, lines) = captured::logged(|| {
            token_request_reply(&host, &authority, None, CredentialAccess::PromptAllowed)
        });

        assert_eq!(refusal(&reply), (TOKEN_REQUEST_REFUSED, NO_TOKENS_HELD));
        assert!(authority.asked().is_empty());
        let warned = warnings(&lines);
        assert_eq!(warned.len(), 1, "{lines:?}");
    }

    #[test]
    fn a_failed_renewal_is_refused_with_the_authority_s_message() {
        let host = host();
        let auth = session_auth(&host);
        let authority = RenewingCodex::refusing();

        let reply = token_request_reply(
            &host,
            &authority,
            Some(&auth),
            CredentialAccess::PromptAllowed,
        );

        let (code, message) = refusal(&reply);
        assert_eq!(code, TOKEN_REQUEST_REFUSED);
        assert!(message.contains("acct-cairn"), "{message}");
        assert!(!message.contains("at-1"), "{message}");
        assert_eq!(access_token(&auth), "at-1");
    }

    #[test]
    fn every_kind_of_failed_renewal_is_logged_and_remembered() {
        for kind in [
            CodexRefreshFailureKind::Busy,
            CodexRefreshFailureKind::Transient,
            CodexRefreshFailureKind::Unavailable,
            CodexRefreshFailureKind::Unrecoverable,
        ] {
            let host = host();
            let auth = session_auth(&host);
            let authority = RenewingCodex::refusing_as(kind);

            let (reply, lines) = captured::logged(|| {
                token_request_reply(
                    &host,
                    &authority,
                    Some(&auth),
                    CredentialAccess::PromptAllowed,
                )
            });

            let (_, message) = refusal(&reply);
            let warned = warnings(&lines);
            assert_eq!(warned.len(), 1, "{kind:?}: {lines:?}");
            let line = warned[0];
            assert!(line.contains("Cairn account acct-cairn"), "{line}");
            assert!(line.contains(message), "{line}");
            assert_no_secrets(&lines);

            assert_eq!(
                auth.lock().unwrap().token_refusal().as_deref(),
                Some(message)
            );
            let notice = standing_refusal_notice(Some(&auth)).expect("the refusal stands");
            assert!(notice.contains(message), "{notice}");
        }
    }

    #[test]
    fn a_renewal_clears_a_standing_refusal() {
        let host = host();
        let auth = session_auth(&host);
        token_request_reply(
            &host,
            &RenewingCodex::refusing(),
            Some(&auth),
            CredentialAccess::PromptAllowed,
        );
        assert!(standing_refusal_notice(Some(&auth)).is_some());

        token_request_reply(
            &host,
            &RenewingCodex::default(),
            Some(&auth),
            CredentialAccess::PromptAllowed,
        );

        assert_eq!(auth.lock().unwrap().token_refusal(), None);
        assert_eq!(standing_refusal_notice(Some(&auth)), None);
        assert_eq!(standing_refusal_notice(None), None);
    }

    #[test]
    fn each_renewal_asks_with_the_version_the_last_one_returned() {
        let host = host();
        let auth = session_auth(&host);
        let authority = RenewingCodex::default();

        token_request_reply(
            &host,
            &authority,
            Some(&auth),
            CredentialAccess::PromptAllowed,
        );
        token_request_reply(
            &host,
            &authority,
            Some(&auth),
            CredentialAccess::PromptAllowed,
        );

        let asked: Vec<_> = authority
            .asked()
            .into_iter()
            .map(|request| request.slot)
            .collect();
        assert_eq!(asked, [codex_slot(1, 1), codex_slot(1, 2)]);
    }

    #[test]
    fn a_waiting_session_adopts_a_renewal_whose_refresh_token_did_not_rotate() {
        let host = host();
        let stored = Mutex::new(login(1, 1, "at-1"));
        let spends = std::sync::atomic::AtomicUsize::new(0);
        let renew = |request: CodexRefreshRequest| {
            let mut stored = stored.lock().unwrap();
            if stored.slot == request.slot {
                spends.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                *stored = login(1, stored.slot.generation + 1, "at-2");
            }
            Ok(stored.clone())
        };
        let first = session_auth(&host);
        let second = session_auth(&host);

        refresh_session_tokens(&host, &first, renew).unwrap();
        refresh_session_tokens(&host, &second, renew).unwrap();

        assert_eq!(spends.load(std::sync::atomic::Ordering::SeqCst), 1);
        for auth in [&first, &second] {
            assert_eq!(access_token(auth), "at-2");
            assert_eq!(auth.lock().unwrap().login().slot, codex_slot(1, 2));
        }
    }

    fn answered_after(
        held_meanwhile: CodexSessionLogin,
        late: Result<CodexSessionLogin, CodexRefreshFailure>,
    ) -> (String, Vec<String>) {
        let host = host();
        let auth = session_auth(&host);
        let answer = refresh_session_tokens(&host, &auth, |_| {
            refresh_session_tokens(&host, &auth, |_| Ok(held_meanwhile)).unwrap();
            late
        })
        .unwrap_or_else(|failure| panic!("a newer login was held: {failure}"));
        assert_eq!(answer.access_token, access_token(&auth));
        let registered = host.secrets.lock().unwrap().clone();
        (answer.access_token, registered)
    }

    #[test]
    fn a_late_answer_never_replaces_a_newer_login() {
        for (case, held, late) in [
            ("an older generation", (1, 3), (1, 2)),
            ("the generation already held", (1, 2), (1, 2)),
            ("the version first asked about", (1, 2), (1, 1)),
            ("a slot since recreated", (2, 1), (1, 9)),
        ] {
            let (kept, registered) = answered_after(
                login(held.0, held.1, "at-newer"),
                Ok(login(late.0, late.1, "at-late")),
            );
            assert_eq!(kept, "at-newer", "{case}");
            assert!(!registered.contains(&"at-late".to_string()), "{case}");
        }
    }

    #[test]
    fn a_late_answer_that_is_newer_replaces_the_held_login() {
        for (case, late) in [("a later generation", (1, 3)), ("a recreated slot", (2, 1))] {
            let (kept, registered) =
                answered_after(login(1, 2, "at-held"), Ok(login(late.0, late.1, "at-late")));
            assert_eq!(kept, "at-late", "{case}");
            assert!(registered.contains(&"at-late".to_string()), "{case}");
        }
    }

    #[test]
    fn a_late_failure_does_not_refuse_a_session_that_holds_a_newer_login() {
        let (kept, _) = answered_after(
            login(1, 2, "at-newer"),
            Err(CodexRefreshFailure::unrecoverable(None, "spent elsewhere")),
        );
        assert_eq!(kept, "at-newer");
    }

    #[test]
    fn a_renewed_token_still_being_saved_is_adopted_under_the_version_asked_about() {
        let host = host();
        let auth = session_auth(&host);

        refresh_session_tokens(&host, &auth, |_| Ok(login(1, 1, "at-unsaved"))).unwrap();
        assert_eq!(access_token(&auth), "at-unsaved");

        refresh_session_tokens(&host, &auth, |request| {
            assert_eq!(request.slot, codex_slot(1, 1));
            Ok(login(1, 2, "at-saved"))
        })
        .unwrap();
        assert_eq!(access_token(&auth), "at-saved");
    }

    fn signed_in(host: &Host) {
        let metadata = CredentialStore {
            user_id: "user".to_string(),
            accounts: vec![ProviderAccount {
                id: "acct-cairn".to_string(),
                label: "ChatGPT".to_string(),
                api_provider: ApiProvider::OpenAI,
                source: AccountSource::Configured,
                auth: ProviderAuth::OAuthToken {
                    value: codex_slot(1, 4).slot_ref,
                },
                project_id: None,
                sort_order: 0,
                created_at: 0,
                last_used_at: None,
                email: None,
                plan: None,
                plan_choice: None,
                health: None,
            }],
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: Default::default(),
        };
        host.store
            .update_metadata(|| Ok(metadata.into()), |_| Ok(((), true)))
            .unwrap();
    }

    struct SealedLogin(Result<Option<(u64, String)>, Unavailable>);

    impl AccountSecrets for SealedLogin {
        fn open_without_prompting(&self) -> Result<(), Unavailable> {
            Ok(())
        }

        fn resolve(
            &self,
            _slot: &SecretRef,
            _field: &str,
            _provider: &str,
            _account_id: &str,
            _purpose: &str,
        ) -> Result<Option<BrokeredSecret>, Unavailable> {
            panic!("a session reads its login and version together")
        }
        fn put(
            &self,
            _provider: &str,
            _locator: Locator,
            _label: String,
            _value: SlotValue,
            _provenance: Provenance,
        ) -> Result<SlotMeta, StoreError> {
            panic!("a session never writes a slot")
        }
        fn read_slot(
            &self,
            slot: &SecretRef,
            fields: &[&str],
            _provider: &str,
            account_id: &str,
            _purpose: &str,
        ) -> Result<Option<crate::accounts::AccountSlotSnapshot>, Unavailable> {
            assert_eq!(
                (slot, account_id),
                (&codex_slot(1, 4).slot_ref, "acct-cairn")
            );
            Ok(self.0.clone()?.map(|(generation, json)| {
                let value = BrokeredSecret::registered(json, SecretId::new("sealed-login"));
                (
                    Expected {
                        slot_ref: slot.clone(),
                        generation,
                    },
                    BTreeMap::from([(fields[0].to_string(), value)]),
                )
            }))
        }
        fn ready_to_replace(
            &self,
            _locator: &Locator,
            _expected: &Expected,
        ) -> Result<bool, StoreError> {
            panic!("a session never writes a slot")
        }
        fn put_if(
            &self,
            _provider: &str,
            _locator: Locator,
            _label: String,
            _value: SlotValue,
            _provenance: Provenance,
            _expected: &Expected,
        ) -> Result<Option<SlotMeta>, StoreError> {
            panic!("a session never writes a slot")
        }
        fn remove_if(&self, _locator: &Locator, _expected: &Expected) -> Result<bool, StoreError> {
            panic!("a session never writes a slot")
        }
    }

    #[test]
    fn a_session_opens_on_the_sealed_login_and_the_version_read_with_it() {
        let sealed = json!({"tokens": {
            "id_token": "id-1",
            "access_token": "at-1",
            "refresh_token": "rt-1",
            "account_id": "chatgpt-1",
        }});
        let mut host = host();
        host.account_secrets = Some(Arc::new(SealedLogin(Ok(Some((4, sealed.to_string()))))));
        signed_in(&host);

        let state =
            CodexAuthState::open(&host, "acct-cairn", CredentialAccess::PromptAllowed).unwrap();

        assert_eq!(state.login().access_token, "at-1");
        assert_eq!(state.login().chatgpt_account_id, "chatgpt-1");
        assert_eq!(
            state.refresh_request(),
            CodexRefreshRequest {
                cairn_account_id: "acct-cairn".to_string(),
                slot: codex_slot(1, 4),
            }
        );
        let registered = host.secrets.lock().unwrap();
        for token in ["id-1", "at-1", "rt-1"] {
            assert!(registered.iter().any(|secret| secret == token), "{token}");
        }
    }

    #[test]
    fn an_unavailable_store_is_not_reported_as_a_missing_account() {
        let mut host = host();
        host.account_secrets = Some(Arc::new(SealedLogin(Err(Unavailable::new("locked")))));
        let error = |account| {
            CodexAuthState::open(&host, account, CredentialAccess::PromptAllowed)
                .err()
                .unwrap()
        };
        let not_connected = |error: LoginError| matches!(error, LoginError::Other(reason) if reason.contains("no longer a connected"));
        assert!(not_connected(error("acct-cairn")));

        signed_in(&host);

        let unavailable = error("acct-cairn");
        assert!(
            matches!(&unavailable, LoginError::Unavailable(reason) if reason.contains("locked")),
            "{unavailable:?}"
        );
        assert!(not_connected(error("acct-other")));
    }

    fn access_token_expiring_in(secs_from_now: i64) -> String {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let claims = json!({"exp": now + secs_from_now});
        format!(
            "e30.{}.at-1",
            URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes())
        )
    }

    fn launching_auth(host: &Host, secs_from_now: i64) -> Arc<Mutex<CodexAuthState>> {
        auth_holding(host, login(1, 1, &access_token_expiring_in(secs_from_now)))
    }

    #[test]
    fn a_launch_on_an_expired_access_token_renews_it_first() {
        let host = host();
        let auth = launching_auth(&host, -60);
        let authority = RenewingCodex::default();

        let (outcome, lines) = captured::logged(|| {
            renew_for_launch(&host, &authority, &auth, CredentialAccess::PromptAllowed)
        });

        outcome.expect("the launch goes ahead on renewed tokens");
        let asked = authority.asked();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].cairn_account_id, "acct-cairn");
        assert_eq!(asked[0].slot, codex_slot(1, 1));
        assert_eq!(access_token(&auth), "at-2");
        assert!(
            lines.iter().any(|(level, line)| *level == log::Level::Info
                && line.contains("Renewed Codex tokens for Cairn account acct-cairn")
                && line.contains("before launch")),
            "{lines:?}"
        );
        assert_no_secrets(&lines);
    }

    #[test]
    fn a_launch_inside_the_renewal_margin_renews_first() {
        let host = host();
        let auth = launching_auth(&host, LAUNCH_RENEWAL_MARGIN_SECS - 60);
        let authority = RenewingCodex::default();

        renew_for_launch(&host, &authority, &auth, CredentialAccess::PromptAllowed).unwrap();

        assert_eq!(authority.asked().len(), 1);
        assert_eq!(access_token(&auth), "at-2");
    }

    #[test]
    fn a_launch_on_a_live_access_token_spends_nothing() {
        let host = host();
        let auth = launching_auth(&host, 3 * 24 * 60 * 60);
        let authority = RenewingCodex::default();

        for auth in [auth, session_auth(&host)] {
            renew_for_launch(&host, &authority, &auth, CredentialAccess::PromptAllowed).unwrap();
        }

        assert!(authority.asked().is_empty());
    }

    #[test]
    fn an_unrecoverable_renewal_refuses_the_launch_with_the_operator_message() {
        let host = host();
        let auth = launching_auth(&host, -60);

        let (outcome, lines) = captured::logged(|| {
            renew_for_launch(
                &host,
                &RenewingCodex::refusing(),
                &auth,
                CredentialAccess::PromptAllowed,
            )
        });

        let failure = outcome.expect_err("a launch on dead tokens is refused");
        let message = failure.operator_message();
        assert!(message.contains("acct-cairn"), "{message}");
        let warned = warnings(&lines);
        assert_eq!(warned.len(), 1, "{lines:?}");
        assert_no_secrets(&lines);
    }

    #[test]
    fn a_busy_or_transient_renewal_launches_on_the_current_tokens() {
        for kind in [
            CodexRefreshFailureKind::Busy,
            CodexRefreshFailureKind::Transient,
        ] {
            let host = host();
            let auth = launching_auth(&host, -60);
            let before = access_token(&auth);

            let (outcome, lines) = captured::logged(|| {
                renew_for_launch(
                    &host,
                    &RenewingCodex::refusing_as(kind),
                    &auth,
                    CredentialAccess::NoPrompt,
                )
            });

            outcome.unwrap_or_else(|failure| panic!("{kind:?} refused the launch: {failure}"));
            assert_eq!(access_token(&auth), before);
            let warned = warnings(&lines);
            assert_eq!(warned.len(), 1, "{kind:?}: {lines:?}");
        }
    }

    #[test]
    fn a_store_that_closes_before_the_renewal_refuses_only_a_launch_that_may_not_prompt() {
        let host = host();
        let auth = launching_auth(&host, -60);
        let closed = RenewingCodex::refusing_as(CodexRefreshFailureKind::Unavailable);

        let refused = renew_for_launch(&host, &closed, &auth, CredentialAccess::NoPrompt)
            .expect_err("an automatic launch waits for the store");
        assert_eq!(refused.kind, CodexRefreshFailureKind::Unavailable);

        renew_for_launch(&host, &closed, &auth, CredentialAccess::PromptAllowed)
            .expect("a person's launch goes ahead on the tokens it holds");
    }

    #[test]
    fn a_session_opened_without_prompting_never_uses_the_prompting_read() {
        let mut host = host();
        host.account_secrets = Some(Arc::new(SealedLogin(Ok(None))));
        signed_in(&host);
        let opened = |access| {
            CodexAuthState::open(&host, "acct-cairn", access)
                .err()
                .unwrap()
        };

        assert!(matches!(
            opened(CredentialAccess::NoPrompt),
            LoginError::Unavailable(_)
        ));
        assert!(
            matches!(
                opened(CredentialAccess::PromptAllowed),
                LoginError::Other(_)
            ),
            "only the prompting read reaches the empty slot"
        );
    }
}
