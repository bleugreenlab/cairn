use std::path::PathBuf;
use std::sync::Arc;

use cairn_platform::services::process::ProcessSpawner;

use crate::accounts::{
    AccountInfo, CredentialAccess, CredentialStoreHandle, LoginError, RoutedProvider,
};
pub use crate::claude::tokens::ClaudeSessionCredential;
use crate::codex::tokens::{
    CodexAuthState, CodexRefreshFailure, CodexRefreshRequest, CodexSessionLogin,
};
use crate::interface::session::{Secret, SecretEnv};
pub use crate::sign_in::{
    store_codex_sign_in, PendingSignIn, SignInError, SignInFailureKind, SignInFuture,
    SignInOutcome, SignInReason, SignInRecordError, SignInRequest, SignInStart, SignInStatus,
    SignInTarget, SubmitCodeResult, UserCode,
};
use crate::types::usage::{ProviderUsageResetResult, ProviderUsageSnapshot};
use serde_json::Value;

pub const NO_SUBSCRIPTION_SUPPORT: &str = "this build of Cairn has no subscription support";

pub trait ModelHost: Send + Sync {
    fn store(&self) -> &CredentialStoreHandle;
    fn account_secrets(&self) -> Option<Arc<dyn crate::accounts::AccountSecrets>> {
        None
    }
    fn credential_provenance(
        &self,
        _via: crate::accounts::Via,
    ) -> Result<crate::accounts::Provenance, String> {
        Err("this host cannot write a sign-in".into())
    }
    fn process_spawner(&self) -> &dyn ProcessSpawner;
    fn claude_path(&self) -> Result<String, String>;
    fn codex_path(&self) -> Result<String, String>;
    fn credentials_published(&self);
    fn register_secret(&self, provider: &str, key: &str, value: &str);

    fn is_managed_claude_account(&self, id: &str, project_id: Option<&str>) -> bool;
    fn add_claude_profile_account(&self, project_id: Option<String>)
        -> Result<AccountInfo, String>;
    fn remove_account(&self, id: &str);
    fn record_claude_sign_in(
        &self,
        id: &str,
        email: Option<String>,
        plan: Option<String>,
    ) -> Result<AccountInfo, String>;
    fn record_codex_sign_in(
        &self,
        auth_json: String,
        project_id: Option<String>,
        target: &SignInTarget,
    ) -> Result<AccountInfo, SignInRecordError>;
    // WHY: asked after a completion has claimed the sign-in's ending and before it stores anything, so
    // a device whose access ended in between leaves no login behind. The answer is kept until the login
    // is stored, because it may hold off what would withdraw it.
    fn sign_in_may_complete(&self, _sign_in_ref: &str) -> Result<CompletionHold, String> {
        Ok(CompletionHold::default())
    }
    fn sign_in_settled(&self, sign_in_ref: &str, provider: RoutedProvider, outcome: SignInOutcome);
}

#[derive(Default)]
#[must_use]
pub struct CompletionHold {
    _held: Option<Box<dyn Send>>,
}

impl CompletionHold {
    pub fn new(held: impl Send + 'static) -> Self {
        Self {
            _held: Some(Box::new(held)),
        }
    }
}

pub trait Subscriptions: Send + Sync {
    fn claude_home(&self, host: &dyn ModelHost, account_id: &str) -> Option<PathBuf>;
    fn prepare_claude_home(
        &self,
        host: &dyn ModelHost,
        account_id: &str,
    ) -> Result<PathBuf, String>;
    fn claude_home_signed_in(&self, host: &dyn ModelHost, account_id: &str) -> bool;
    fn drain_renewals(
        &self,
        _host: &dyn ModelHost,
        _wait: std::time::Duration,
    ) -> Result<(), String> {
        Err("this build cannot show that no login is being renewed".into())
    }
    // WHY: a renewed login that is not saved yet keeps its account lease, so only the
    // implementation that renewed it can let a new sign-in take its place. `publish` runs
    // under the lease; the unsaved login is dropped if it succeeds and kept if it fails.
    fn replace_login(
        &self,
        host: &dyn ModelHost,
        provider: crate::accounts::ApiProvider,
        account_id: &str,
        publish: &mut dyn FnMut() -> Result<(), String>,
    ) -> Result<(), String> {
        let _lease = crate::accounts::lease::acquire_credential_lease(
            host.store().config_dir(),
            &crate::accounts::account_lease_scope(provider, account_id),
            crate::accounts::lease::DEFAULT_LEASE_WAIT,
        )
        .map_err(|error| error.to_string())?;
        publish()
    }
    fn settle_cli_logins(&self, _host: &dyn ModelHost, _take_over: bool) -> Result<(), String> {
        Err("this build cannot show that no sign-in is left in a CLI home".into())
    }
    // WHY: callers release before removing the account row, because revoking the
    // refresh token needs the credential the row removal deletes.
    fn release_claude_home(&self, host: &dyn ModelHost, account_id: &str) -> Result<(), String>;
    fn claude_session_credential(
        &self,
        host: &dyn ModelHost,
        account_id: &str,
        access: CredentialAccess,
    ) -> Result<ClaudeSessionCredential, LoginError>;
    // WHY: a renewed login can be waiting to be saved, and only the implementation that renewed
    // it holds that copy, so nothing outside it reads a subscription's slot for a session.
    fn current_claude_credential(
        &self,
        host: &dyn ModelHost,
        account_id: &str,
        access: CredentialAccess,
    ) -> Result<Option<ClaudeSessionCredential>, LoginError>;
    fn current_codex_login(
        &self,
        host: &dyn ModelHost,
        account_id: &str,
        access: CredentialAccess,
    ) -> Result<CodexSessionLogin, LoginError>;
    fn renew_claude_credentials(
        &self,
        host: &dyn ModelHost,
        access: CredentialAccess,
    ) -> Vec<String>;
    fn renew_codex_credentials(
        &self,
        host: &dyn ModelHost,
        access: CredentialAccess,
    ) -> Vec<String>;
    // WHY: nothing is returned, because the record that stays in the home is what says a login is
    // still in doubt.
    fn retry_unsaved_renewals(&self, _host: &dyn ModelHost) {}
    fn claude_credential_rejected(
        &self,
        host: &dyn ModelHost,
        account_id: &str,
        generation: u64,
    ) -> Result<ClaudeSessionCredential, String>;
    fn migrate_claude_homes(&self, host: &dyn ModelHost) -> Vec<String>;

    fn probe_usage(
        &self,
        host: &dyn ModelHost,
        provider: RoutedProvider,
        account_id: Option<&str>,
        access: CredentialAccess,
    ) -> (ProviderUsageSnapshot, Option<String>);
    fn credential_generation(
        &self,
        host: &dyn ModelHost,
        provider: RoutedProvider,
        account_id: &str,
    ) -> Option<String>;
    // WHY: a usage-reset credit cannot be refunded, so it is spent only on the
    // account the caller names; there is no default account.
    fn consume_usage_reset(
        &self,
        host: &dyn ModelHost,
        provider: RoutedProvider,
        account_id: &str,
    ) -> Result<ProviderUsageResetResult, String>;

    fn codex_session_login(
        &self,
        host: &dyn ModelHost,
        auth: &CodexAuthState,
    ) -> Result<Secret<Value>, String>;

    fn refresh_codex(
        &self,
        host: &dyn ModelHost,
        request: CodexRefreshRequest,
        access: crate::accounts::CredentialAccess,
    ) -> Result<CodexSessionLogin, CodexRefreshFailure>;

    fn start_sign_in(
        &self,
        host: Arc<dyn ModelHost>,
        request: SignInRequest,
    ) -> SignInFuture<Result<SignInStart, SignInError>>;
    fn sign_in_status(&self, sign_in_ref: &str) -> Result<SignInStatus, SignInError>;
    fn submit_sign_in_code(
        &self,
        host: Arc<dyn ModelHost>,
        sign_in_ref: String,
        code: String,
    ) -> SignInFuture<Result<SubmitCodeResult, SignInError>>;
    fn cancel_sign_in(&self, host: &dyn ModelHost, sign_in_ref: &str) -> bool;
    fn pending_sign_ins(&self) -> Vec<PendingSignIn>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Unsubscribed;

fn unsupported_usage(provider: RoutedProvider) -> ProviderUsageSnapshot {
    ProviderUsageSnapshot::unsupported(
        provider.backend(),
        "subscription_usage",
        NO_SUBSCRIPTION_SUPPORT,
    )
}

impl Subscriptions for Unsubscribed {
    fn settle_cli_logins(&self, _host: &dyn ModelHost, _take_over: bool) -> Result<(), String> {
        Ok(())
    }

    fn drain_renewals(
        &self,
        _host: &dyn ModelHost,
        _wait: std::time::Duration,
    ) -> Result<(), String> {
        Ok(())
    }

    fn claude_home(&self, _host: &dyn ModelHost, _account_id: &str) -> Option<PathBuf> {
        None
    }

    fn prepare_claude_home(
        &self,
        _host: &dyn ModelHost,
        _account_id: &str,
    ) -> Result<PathBuf, String> {
        Err(format!(
            "Managed Claude accounts are unavailable: {NO_SUBSCRIPTION_SUPPORT}."
        ))
    }

    fn claude_home_signed_in(&self, _host: &dyn ModelHost, _account_id: &str) -> bool {
        false
    }

    fn release_claude_home(&self, _host: &dyn ModelHost, _account_id: &str) -> Result<(), String> {
        Ok(())
    }

    fn claude_session_credential(
        &self,
        host: &dyn ModelHost,
        account_id: &str,
        _access: CredentialAccess,
    ) -> Result<ClaudeSessionCredential, LoginError> {
        self.prepare_claude_home(host, account_id)?;
        Ok(ClaudeSessionCredential {
            env: SecretEnv::new(),
            generation: 0,
            published_at_ms: None,
        })
    }

    fn current_claude_credential(
        &self,
        _host: &dyn ModelHost,
        _account_id: &str,
        _access: CredentialAccess,
    ) -> Result<Option<ClaudeSessionCredential>, LoginError> {
        Err(LoginError::Other(format!(
            "Managed Claude accounts are unavailable: {NO_SUBSCRIPTION_SUPPORT}."
        )))
    }

    fn current_codex_login(
        &self,
        _host: &dyn ModelHost,
        _account_id: &str,
        _access: CredentialAccess,
    ) -> Result<CodexSessionLogin, LoginError> {
        Err(LoginError::Other(format!(
            "Codex subscription accounts are unavailable: {NO_SUBSCRIPTION_SUPPORT}."
        )))
    }

    fn renew_claude_credentials(
        &self,
        _host: &dyn ModelHost,
        _access: CredentialAccess,
    ) -> Vec<String> {
        Vec::new()
    }

    fn renew_codex_credentials(
        &self,
        _host: &dyn ModelHost,
        _access: CredentialAccess,
    ) -> Vec<String> {
        Vec::new()
    }

    fn claude_credential_rejected(
        &self,
        _host: &dyn ModelHost,
        _account_id: &str,
        _generation: u64,
    ) -> Result<ClaudeSessionCredential, String> {
        Err(format!(
            "Managed Claude accounts are unavailable: {NO_SUBSCRIPTION_SUPPORT}."
        ))
    }

    fn migrate_claude_homes(&self, _host: &dyn ModelHost) -> Vec<String> {
        Vec::new()
    }

    fn probe_usage(
        &self,
        _host: &dyn ModelHost,
        provider: RoutedProvider,
        _account_id: Option<&str>,
        _access: CredentialAccess,
    ) -> (ProviderUsageSnapshot, Option<String>) {
        (unsupported_usage(provider), None)
    }

    fn credential_generation(
        &self,
        _host: &dyn ModelHost,
        _provider: RoutedProvider,
        _account_id: &str,
    ) -> Option<String> {
        None
    }

    fn consume_usage_reset(
        &self,
        _host: &dyn ModelHost,
        _provider: RoutedProvider,
        _account_id: &str,
    ) -> Result<ProviderUsageResetResult, String> {
        Err(format!(
            "Usage resets are unavailable: {NO_SUBSCRIPTION_SUPPORT}."
        ))
    }

    fn codex_session_login(
        &self,
        _host: &dyn ModelHost,
        _auth: &CodexAuthState,
    ) -> Result<Secret<Value>, String> {
        Err(format!(
            "Codex subscription accounts are unavailable: {NO_SUBSCRIPTION_SUPPORT}."
        ))
    }

    fn refresh_codex(
        &self,
        _host: &dyn ModelHost,
        _request: CodexRefreshRequest,
        _access: crate::accounts::CredentialAccess,
    ) -> Result<CodexSessionLogin, CodexRefreshFailure> {
        Err(CodexRefreshFailure::unrecoverable(
            None,
            NO_SUBSCRIPTION_SUPPORT,
        ))
    }

    fn start_sign_in(
        &self,
        host: Arc<dyn ModelHost>,
        request: SignInRequest,
    ) -> SignInFuture<Result<SignInStart, SignInError>> {
        Box::pin(async move {
            let message =
                format!("Subscription sign-in is unavailable: {NO_SUBSCRIPTION_SUPPORT}.");
            host.sign_in_settled(
                &request.sign_in_ref,
                request.provider,
                SignInOutcome::Failed {
                    kind: SignInFailureKind::Other,
                    account_id: request.target.account_id().map(ToString::to_string),
                    reason: SignInReason::cairn(message.clone()),
                },
            );
            Err(SignInError::Failed(message))
        })
    }

    fn sign_in_status(&self, _sign_in_ref: &str) -> Result<SignInStatus, SignInError> {
        Err(no_pending_sign_in())
    }

    fn submit_sign_in_code(
        &self,
        _host: Arc<dyn ModelHost>,
        _sign_in_ref: String,
        _code: String,
    ) -> SignInFuture<Result<SubmitCodeResult, SignInError>> {
        Box::pin(async { Err(no_pending_sign_in()) })
    }

    fn cancel_sign_in(&self, _host: &dyn ModelHost, _sign_in_ref: &str) -> bool {
        false
    }

    fn pending_sign_ins(&self) -> Vec<PendingSignIn> {
        Vec::new()
    }
}

pub fn no_pending_sign_in() -> SignInError {
    SignInError::BadRequest("That sign-in session has expired. Start signing in again.".to_string())
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use crate::accounts::{
        provider_locator, ApiProvider, Expected, ProviderAuth, ProviderSlotVersion, SlotValue, Via,
        OAUTH_FIELD,
    };
    use crate::claude::tokens::ClaudeOAuth;
    use crate::codex::tokens::{
        parse_codex_oauth_tokens, CodexAccountRef, CodexRefreshFailureKind,
    };

    #[derive(Debug, Clone)]
    pub struct TempHomes {
        pub root: PathBuf,
        sign_ins: Arc<Mutex<BTreeMap<String, ScriptedSignIn>>>,
        usage: Arc<Mutex<Option<ScriptedUsage>>>,
        generation: Arc<Mutex<Option<String>>>,
        probes: Arc<Mutex<Vec<CredentialAccess>>>,
        reset_outcome: Arc<Mutex<Option<String>>>,
        resets_spent: Arc<Mutex<Vec<String>>>,
        renewals_retried: Arc<std::sync::atomic::AtomicUsize>,
    }

    type ScriptedUsage = (ProviderUsageSnapshot, Option<String>);

    #[derive(Debug, Clone)]
    struct ScriptedSignIn {
        provider: RoutedProvider,
        target: SignInTarget,
        account_id: Option<String>,
        provisional: bool,
        project_id: Option<String>,
        started_at: i64,
        user_code: Option<UserCode>,
    }

    #[derive(Debug, Clone, Default)]
    pub struct RotatingClaude {
        pub due: Vec<String>,
    }

    impl RotatingClaude {
        pub fn rotate(host: &dyn ModelHost, account_id: &str) -> ClaudeOAuth {
            let now = chrono::Utc::now().timestamp_millis();
            let (version, current) =
                sealed_claude_login(host, account_id, CredentialAccess::PromptAllowed)
                    .expect("read a sealed Claude credential");
            let next = current.rotated(
                &format!("at-{}", current.generation() + 1),
                None,
                now + 8 * 60 * 60 * 1000,
                None,
                None,
                now,
            );
            host.account_secrets()
                .expect("a secret store")
                .put_if(
                    ApiProvider::Anthropic.as_str(),
                    provider_locator(account_id).unwrap(),
                    "Claude".to_string(),
                    SlotValue::single(OAUTH_FIELD, next.to_json().into()),
                    host.credential_provenance(Via::Refresh).unwrap(),
                    &version,
                )
                .expect("seal a rotated Claude credential")
                .expect("the slot did not change while it was rotated");
            host.credentials_published();
            next
        }
    }

    fn sealed_login(
        host: &dyn ModelHost,
        provider: ApiProvider,
        account_id: &str,
        access: CredentialAccess,
    ) -> Result<(Expected, String), LoginError> {
        let metadata = host.store().metadata().map_err(LoginError::Unavailable)?;
        let slot = metadata
            .iter()
            .flat_map(|metadata| &metadata.accounts)
            .find(|account| account.id == account_id && account.api_provider == provider)
            .and_then(|account| match &account.auth {
                ProviderAuth::ClaudeProfile { oauth } => oauth.as_ref(),
                ProviderAuth::OAuthToken { value } => Some(value),
                _ => None,
            })
            .ok_or_else(|| format!("{account_id} is no longer a connected subscription"))?;
        let (version, fields) = host
            .account_secrets()
            .ok_or_else(|| LoginError::Unavailable("no secret store".to_string()))?
            .read_slot_with_access(
                slot,
                &[OAUTH_FIELD],
                provider.as_str(),
                account_id,
                "test session",
                access,
            )?
            .ok_or_else(|| "the slot is missing".to_string())?;
        let sealed = fields
            .get(OAUTH_FIELD)
            .ok_or_else(|| "the slot has no login".to_string())?;
        Ok((version, sealed.expose().to_string()))
    }

    fn sealed_claude_login(
        host: &dyn ModelHost,
        account_id: &str,
        access: CredentialAccess,
    ) -> Result<(Expected, ClaudeOAuth), LoginError> {
        let (version, json) = sealed_login(host, ApiProvider::Anthropic, account_id, access)?;
        let oauth = ClaudeOAuth::parse(&json)?;
        host.register_secret(
            ApiProvider::Anthropic.as_str(),
            &format!("{account_id}/access"),
            oauth.access_token(),
        );
        Ok((version, oauth))
    }

    fn sealed_claude_credential(
        host: &dyn ModelHost,
        account_id: &str,
        access: CredentialAccess,
    ) -> Result<Option<ClaudeSessionCredential>, LoginError> {
        let (_, oauth) = sealed_claude_login(host, account_id, access)?;
        Ok(Some(ClaudeSessionCredential::for_push(&oauth)))
    }

    fn sealed_codex_login(
        host: &dyn ModelHost,
        account_id: &str,
        access: CredentialAccess,
    ) -> Result<CodexSessionLogin, LoginError> {
        let (version, json) = sealed_login(host, ApiProvider::OpenAI, account_id, access)?;
        let slot = ProviderSlotVersion {
            slot_ref: version.slot_ref,
            generation: version.generation,
        };
        Ok(CodexSessionLogin::new(
            slot,
            &parse_codex_oauth_tokens(&json)?,
        )?)
    }

    impl Subscriptions for RotatingClaude {
        fn claude_home(&self, host: &dyn ModelHost, account_id: &str) -> Option<PathBuf> {
            Unsubscribed.claude_home(host, account_id)
        }

        fn prepare_claude_home(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
        ) -> Result<PathBuf, String> {
            Unsubscribed.prepare_claude_home(host, account_id)
        }

        fn claude_home_signed_in(&self, host: &dyn ModelHost, account_id: &str) -> bool {
            Unsubscribed.claude_home_signed_in(host, account_id)
        }

        fn release_claude_home(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
        ) -> Result<(), String> {
            Unsubscribed.release_claude_home(host, account_id)
        }

        fn claude_session_credential(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            _access: CredentialAccess,
        ) -> Result<ClaudeSessionCredential, LoginError> {
            Ok(ClaudeSessionCredential::for_push(&Self::rotate(
                host, account_id,
            )))
        }

        fn current_claude_credential(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            access: CredentialAccess,
        ) -> Result<Option<ClaudeSessionCredential>, LoginError> {
            sealed_claude_credential(host, account_id, access)
        }

        fn current_codex_login(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            access: CredentialAccess,
        ) -> Result<CodexSessionLogin, LoginError> {
            Unsubscribed.current_codex_login(host, account_id, access)
        }

        fn renew_claude_credentials(
            &self,
            host: &dyn ModelHost,
            _access: CredentialAccess,
        ) -> Vec<String> {
            for account_id in &self.due {
                Self::rotate(host, account_id);
            }
            self.due.clone()
        }

        fn renew_codex_credentials(
            &self,
            host: &dyn ModelHost,
            access: CredentialAccess,
        ) -> Vec<String> {
            Unsubscribed.renew_codex_credentials(host, access)
        }

        fn claude_credential_rejected(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            generation: u64,
        ) -> Result<ClaudeSessionCredential, String> {
            let (_, current) =
                sealed_claude_login(host, account_id, CredentialAccess::PromptAllowed)?;
            let current = if current.generation() == generation {
                Self::rotate(host, account_id)
            } else {
                current
            };
            Ok(ClaudeSessionCredential::for_push(&current))
        }

        fn migrate_claude_homes(&self, host: &dyn ModelHost) -> Vec<String> {
            Unsubscribed.migrate_claude_homes(host)
        }

        fn probe_usage(
            &self,
            host: &dyn ModelHost,
            provider: RoutedProvider,
            account_id: Option<&str>,
            access: CredentialAccess,
        ) -> (ProviderUsageSnapshot, Option<String>) {
            Unsubscribed.probe_usage(host, provider, account_id, access)
        }

        fn credential_generation(
            &self,
            host: &dyn ModelHost,
            provider: RoutedProvider,
            account_id: &str,
        ) -> Option<String> {
            Unsubscribed.credential_generation(host, provider, account_id)
        }

        fn consume_usage_reset(
            &self,
            host: &dyn ModelHost,
            provider: RoutedProvider,
            account_id: &str,
        ) -> Result<ProviderUsageResetResult, String> {
            Unsubscribed.consume_usage_reset(host, provider, account_id)
        }

        fn codex_session_login(
            &self,
            host: &dyn ModelHost,
            auth: &CodexAuthState,
        ) -> Result<Secret<Value>, String> {
            Unsubscribed.codex_session_login(host, auth)
        }

        fn refresh_codex(
            &self,
            host: &dyn ModelHost,
            request: CodexRefreshRequest,
            access: crate::accounts::CredentialAccess,
        ) -> Result<CodexSessionLogin, CodexRefreshFailure> {
            Unsubscribed.refresh_codex(host, request, access)
        }

        fn start_sign_in(
            &self,
            host: Arc<dyn ModelHost>,
            request: SignInRequest,
        ) -> SignInFuture<Result<SignInStart, SignInError>> {
            Unsubscribed.start_sign_in(host, request)
        }

        fn sign_in_status(&self, sign_in_ref: &str) -> Result<SignInStatus, SignInError> {
            Unsubscribed.sign_in_status(sign_in_ref)
        }

        fn submit_sign_in_code(
            &self,
            host: Arc<dyn ModelHost>,
            sign_in_ref: String,
            code: String,
        ) -> SignInFuture<Result<SubmitCodeResult, SignInError>> {
            Unsubscribed.submit_sign_in_code(host, sign_in_ref, code)
        }

        fn cancel_sign_in(&self, host: &dyn ModelHost, sign_in_ref: &str) -> bool {
            Unsubscribed.cancel_sign_in(host, sign_in_ref)
        }

        fn pending_sign_ins(&self) -> Vec<PendingSignIn> {
            Unsubscribed.pending_sign_ins()
        }
    }

    pub fn codex_slot(slot: u8, generation: u64) -> ProviderSlotVersion {
        serde_json::from_value(serde_json::json!({
            "slotRef": format!("secret-store/sl_{slot:032x}"),
            "generation": generation,
        }))
        .expect("a well-formed slot version")
    }

    #[derive(Debug, Clone, Default)]
    pub struct RenewingCodex {
        asked: Arc<Mutex<Vec<CodexRefreshRequest>>>,
        refuse: Option<CodexRefreshFailureKind>,
    }

    impl RenewingCodex {
        pub fn refusing() -> Self {
            Self::refusing_as(CodexRefreshFailureKind::Unrecoverable)
        }

        pub fn refusing_as(kind: CodexRefreshFailureKind) -> Self {
            Self {
                refuse: Some(kind),
                ..Self::default()
            }
        }

        pub fn asked(&self) -> Vec<CodexRefreshRequest> {
            self.asked.lock().unwrap().clone()
        }
    }

    impl Subscriptions for RenewingCodex {
        fn claude_home(&self, host: &dyn ModelHost, account_id: &str) -> Option<PathBuf> {
            Unsubscribed.claude_home(host, account_id)
        }

        fn prepare_claude_home(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
        ) -> Result<PathBuf, String> {
            Unsubscribed.prepare_claude_home(host, account_id)
        }

        fn claude_home_signed_in(&self, host: &dyn ModelHost, account_id: &str) -> bool {
            Unsubscribed.claude_home_signed_in(host, account_id)
        }

        fn release_claude_home(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
        ) -> Result<(), String> {
            Unsubscribed.release_claude_home(host, account_id)
        }

        fn claude_session_credential(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            access: CredentialAccess,
        ) -> Result<ClaudeSessionCredential, LoginError> {
            Unsubscribed.claude_session_credential(host, account_id, access)
        }

        fn current_claude_credential(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            access: CredentialAccess,
        ) -> Result<Option<ClaudeSessionCredential>, LoginError> {
            Unsubscribed.current_claude_credential(host, account_id, access)
        }

        fn current_codex_login(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            access: CredentialAccess,
        ) -> Result<CodexSessionLogin, LoginError> {
            sealed_codex_login(host, account_id, access)
        }

        fn renew_claude_credentials(
            &self,
            host: &dyn ModelHost,
            access: CredentialAccess,
        ) -> Vec<String> {
            Unsubscribed.renew_claude_credentials(host, access)
        }

        fn renew_codex_credentials(
            &self,
            host: &dyn ModelHost,
            access: CredentialAccess,
        ) -> Vec<String> {
            Unsubscribed.renew_codex_credentials(host, access)
        }

        fn claude_credential_rejected(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            generation: u64,
        ) -> Result<ClaudeSessionCredential, String> {
            Unsubscribed.claude_credential_rejected(host, account_id, generation)
        }

        fn migrate_claude_homes(&self, host: &dyn ModelHost) -> Vec<String> {
            Unsubscribed.migrate_claude_homes(host)
        }

        fn probe_usage(
            &self,
            host: &dyn ModelHost,
            provider: RoutedProvider,
            account_id: Option<&str>,
            access: CredentialAccess,
        ) -> (ProviderUsageSnapshot, Option<String>) {
            Unsubscribed.probe_usage(host, provider, account_id, access)
        }

        fn credential_generation(
            &self,
            host: &dyn ModelHost,
            provider: RoutedProvider,
            account_id: &str,
        ) -> Option<String> {
            Unsubscribed.credential_generation(host, provider, account_id)
        }

        fn consume_usage_reset(
            &self,
            host: &dyn ModelHost,
            provider: RoutedProvider,
            account_id: &str,
        ) -> Result<ProviderUsageResetResult, String> {
            Unsubscribed.consume_usage_reset(host, provider, account_id)
        }

        fn codex_session_login(
            &self,
            _host: &dyn ModelHost,
            auth: &CodexAuthState,
        ) -> Result<Secret<Value>, String> {
            let login = auth.login();
            Ok(Secret::new(serde_json::json!({
                "idToken": login.id_token,
                "accessToken": login.access_token,
                "chatgptAccountId": login.chatgpt_account_id,
            })))
        }

        fn refresh_codex(
            &self,
            _host: &dyn ModelHost,
            request: CodexRefreshRequest,
            _access: crate::accounts::CredentialAccess,
        ) -> Result<CodexSessionLogin, CodexRefreshFailure> {
            let renewal = {
                let mut asked = self.asked.lock().unwrap();
                asked.push(request.clone());
                asked.len() + 1
            };
            if let Some(kind) = self.refuse {
                let account = CodexAccountRef {
                    cairn_account_id: request.cairn_account_id,
                    label: "Renewing Codex".to_string(),
                    email: None,
                };
                return Err(CodexRefreshFailure::new(
                    Some(&account),
                    kind,
                    "the scripted authority renews nothing",
                ));
            }
            Ok(CodexSessionLogin {
                slot: ProviderSlotVersion {
                    generation: request.slot.generation + 1,
                    ..request.slot
                },
                id_token: format!("id-{renewal}"),
                access_token: format!("at-{renewal}"),
                chatgpt_account_id: "chatgpt-1".to_string(),
            })
        }

        fn start_sign_in(
            &self,
            host: Arc<dyn ModelHost>,
            request: SignInRequest,
        ) -> SignInFuture<Result<SignInStart, SignInError>> {
            Unsubscribed.start_sign_in(host, request)
        }

        fn sign_in_status(&self, sign_in_ref: &str) -> Result<SignInStatus, SignInError> {
            Unsubscribed.sign_in_status(sign_in_ref)
        }

        fn submit_sign_in_code(
            &self,
            host: Arc<dyn ModelHost>,
            sign_in_ref: String,
            code: String,
        ) -> SignInFuture<Result<SubmitCodeResult, SignInError>> {
            Unsubscribed.submit_sign_in_code(host, sign_in_ref, code)
        }

        fn cancel_sign_in(&self, host: &dyn ModelHost, sign_in_ref: &str) -> bool {
            Unsubscribed.cancel_sign_in(host, sign_in_ref)
        }

        fn pending_sign_ins(&self) -> Vec<PendingSignIn> {
            Unsubscribed.pending_sign_ins()
        }
    }

    pub const SIGN_IN_VERIFIER: &str = "pkce-verifier-never-shown";
    pub const SCRIPTED_USER_CODE: &str = "SCRI-PTED";
    pub const SIGNED_IN_EMAIL: &str = "op@example.com";
    pub const SIGNED_IN_PLAN: &str = "max";

    const SIGNED_IN_MARKER: &str = ".signed-in";

    impl TempHomes {
        pub fn new(root: impl Into<PathBuf>) -> Self {
            Self {
                root: root.into(),
                sign_ins: Arc::default(),
                usage: Arc::default(),
                generation: Arc::default(),
                probes: Arc::default(),
                reset_outcome: Arc::default(),
                resets_spent: Arc::default(),
                renewals_retried: Arc::default(),
            }
        }

        pub fn renewals_retried(&self) -> usize {
            self.renewals_retried
                .load(std::sync::atomic::Ordering::SeqCst)
        }

        pub fn script_reset(&self, outcome: &str) {
            *self.reset_outcome.lock().unwrap() = Some(outcome.to_string());
        }

        pub fn resets_spent(&self) -> Vec<String> {
            self.resets_spent.lock().unwrap().clone()
        }

        pub fn home(&self, account_id: &str) -> PathBuf {
            self.root.join(account_id)
        }

        pub fn sign_in(&self, account_id: &str) {
            let home = self.home(account_id);
            std::fs::create_dir_all(&home).expect("create test home");
            std::fs::write(home.join(SIGNED_IN_MARKER), "").expect("mark test home");
        }

        pub fn open_url(provider: RoutedProvider) -> String {
            format!(
                "https://{}.invalid/sign-in?state=scripted-state&code_challenge=scripted-challenge",
                provider.backend()
            )
        }

        pub fn script_usage(&self, snapshot: ProviderUsageSnapshot, generation: Option<String>) {
            *self.usage.lock().unwrap() = Some((snapshot, generation));
        }

        pub fn set_generation(&self, generation: Option<String>) {
            *self.generation.lock().unwrap() = generation;
        }

        pub fn probe_count(&self) -> usize {
            self.probed_with().len()
        }

        pub fn probed_with(&self) -> Vec<CredentialAccess> {
            self.probes.lock().unwrap().clone()
        }

        pub fn fail_pending(&self, host: &dyn ModelHost, output: &str) {
            let failed = std::mem::take(&mut *self.sign_ins.lock().unwrap());
            for (sign_in_ref, entry) in failed {
                if entry.provisional {
                    if let Some(id) = &entry.account_id {
                        host.remove_account(id);
                    }
                }
                host.sign_in_settled(
                    &sign_in_ref,
                    entry.provider,
                    SignInOutcome::Failed {
                        kind: SignInFailureKind::ProviderRejected,
                        account_id: entry.account_id.filter(|_| !entry.provisional),
                        reason: SignInReason::from_provider(
                            "The provider refused the sign-in",
                            output,
                        ),
                    },
                );
            }
        }

        pub fn complete_codex(
            &self,
            host: &dyn ModelHost,
            sign_in_ref: &str,
            auth_json: String,
        ) -> Result<AccountInfo, String> {
            let entry = self
                .sign_ins
                .lock()
                .unwrap()
                .remove(sign_in_ref)
                .ok_or("no pending Codex sign-in")?;
            let recorded = host
                .sign_in_may_complete(sign_in_ref)
                .map_err(SignInRecordError::other)
                .and_then(|_hold| {
                    host.record_codex_sign_in(auth_json, entry.project_id, &entry.target)
                });
            let account = match recorded {
                Ok(account) => account,
                Err(error) => {
                    host.sign_in_settled(
                        sign_in_ref,
                        RoutedProvider::Codex,
                        SignInOutcome::Failed {
                            kind: error.kind,
                            account_id: entry.target.account_id().map(ToString::to_string),
                            reason: SignInReason::cairn(error.message.clone()),
                        },
                    );
                    return Err(error.message);
                }
            };
            host.sign_in_settled(
                sign_in_ref,
                RoutedProvider::Codex,
                SignInOutcome::Completed {
                    account_id: account.id.clone(),
                    email: None,
                    plan: None,
                },
            );
            Ok(account)
        }

        fn now() -> i64 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_secs() as i64)
                .unwrap_or_default()
        }
    }

    impl Subscriptions for TempHomes {
        fn retry_unsaved_renewals(&self, _host: &dyn ModelHost) {
            self.renewals_retried
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        fn claude_home(&self, _host: &dyn ModelHost, account_id: &str) -> Option<PathBuf> {
            Some(self.home(account_id))
        }

        fn prepare_claude_home(
            &self,
            _host: &dyn ModelHost,
            account_id: &str,
        ) -> Result<PathBuf, String> {
            let home = self.home(account_id);
            std::fs::create_dir_all(&home).map_err(|err| err.to_string())?;
            Ok(home)
        }

        fn claude_home_signed_in(&self, _host: &dyn ModelHost, account_id: &str) -> bool {
            self.home(account_id).join(SIGNED_IN_MARKER).exists()
        }

        fn release_claude_home(
            &self,
            _host: &dyn ModelHost,
            account_id: &str,
        ) -> Result<(), String> {
            let home = self.home(account_id);
            if home.exists() {
                std::fs::remove_dir_all(&home).map_err(|err| err.to_string())?;
            }
            Ok(())
        }

        fn claude_session_credential(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            _access: CredentialAccess,
        ) -> Result<ClaudeSessionCredential, LoginError> {
            let home = self.prepare_claude_home(host, account_id)?;
            Ok(ClaudeSessionCredential {
                env: SecretEnv::new().with("CLAUDE_CONFIG_DIR", home.to_string_lossy()),
                generation: 0,
                published_at_ms: None,
            })
        }

        fn current_claude_credential(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            access: CredentialAccess,
        ) -> Result<Option<ClaudeSessionCredential>, LoginError> {
            sealed_claude_credential(host, account_id, access)
        }

        fn current_codex_login(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            access: CredentialAccess,
        ) -> Result<CodexSessionLogin, LoginError> {
            sealed_codex_login(host, account_id, access)
        }

        fn renew_claude_credentials(
            &self,
            host: &dyn ModelHost,
            access: CredentialAccess,
        ) -> Vec<String> {
            Unsubscribed.renew_claude_credentials(host, access)
        }

        fn renew_codex_credentials(
            &self,
            host: &dyn ModelHost,
            access: CredentialAccess,
        ) -> Vec<String> {
            Unsubscribed.renew_codex_credentials(host, access)
        }

        fn claude_credential_rejected(
            &self,
            host: &dyn ModelHost,
            account_id: &str,
            generation: u64,
        ) -> Result<ClaudeSessionCredential, String> {
            Unsubscribed.claude_credential_rejected(host, account_id, generation)
        }

        fn migrate_claude_homes(&self, host: &dyn ModelHost) -> Vec<String> {
            Unsubscribed.migrate_claude_homes(host)
        }

        fn probe_usage(
            &self,
            host: &dyn ModelHost,
            provider: RoutedProvider,
            account_id: Option<&str>,
            access: CredentialAccess,
        ) -> (ProviderUsageSnapshot, Option<String>) {
            self.probes.lock().unwrap().push(access);
            match self.usage.lock().unwrap().clone() {
                Some(scripted) => scripted,
                None => Unsubscribed.probe_usage(host, provider, account_id, access),
            }
        }

        fn credential_generation(
            &self,
            _host: &dyn ModelHost,
            _provider: RoutedProvider,
            _account_id: &str,
        ) -> Option<String> {
            self.generation.lock().unwrap().clone()
        }

        fn consume_usage_reset(
            &self,
            host: &dyn ModelHost,
            provider: RoutedProvider,
            account_id: &str,
        ) -> Result<ProviderUsageResetResult, String> {
            self.resets_spent
                .lock()
                .unwrap()
                .push(account_id.to_string());
            let Some(outcome) = self.reset_outcome.lock().unwrap().clone() else {
                return Unsubscribed.consume_usage_reset(host, provider, account_id);
            };
            let snapshot = match self.usage.lock().unwrap().clone() {
                Some((snapshot, _)) => snapshot,
                None => unsupported_usage(provider),
            };
            Ok(ProviderUsageResetResult { outcome, snapshot })
        }

        fn codex_session_login(
            &self,
            host: &dyn ModelHost,
            auth: &CodexAuthState,
        ) -> Result<Secret<Value>, String> {
            Unsubscribed.codex_session_login(host, auth)
        }

        fn refresh_codex(
            &self,
            host: &dyn ModelHost,
            request: CodexRefreshRequest,
            access: crate::accounts::CredentialAccess,
        ) -> Result<CodexSessionLogin, CodexRefreshFailure> {
            Unsubscribed.refresh_codex(host, request, access)
        }

        fn start_sign_in(
            &self,
            host: Arc<dyn ModelHost>,
            request: SignInRequest,
        ) -> SignInFuture<Result<SignInStart, SignInError>> {
            let sign_ins = self.sign_ins.clone();
            Box::pin(async move {
                host.register_secret(
                    request.provider.backend(),
                    "sign_in_verifier",
                    SIGN_IN_VERIFIER,
                );
                let fail = |message: String| {
                    host.sign_in_settled(
                        &request.sign_in_ref,
                        request.provider,
                        SignInOutcome::Failed {
                            kind: SignInFailureKind::Other,
                            account_id: request.target.account_id().map(ToString::to_string),
                            reason: SignInReason::cairn(message.clone()),
                        },
                    );
                    Err(SignInError::Failed(message))
                };
                let (account_id, provisional) =
                    match (request.provider, request.target.account_id()) {
                        (RoutedProvider::Claude, Some(id)) => {
                            if !host.is_managed_claude_account(id, request.project_id.as_deref()) {
                                return fail(format!("Managed Claude account not found: {id}"));
                            }
                            (Some(id.to_string()), false)
                        }
                        (RoutedProvider::Claude, None) => {
                            match host.add_claude_profile_account(request.project_id.clone()) {
                                Ok(account) => (Some(account.id), true),
                                Err(error) => return fail(error),
                            }
                        }
                        (RoutedProvider::Agy, _) => {
                            return fail(
                                "Antigravity sign-in requires its local CLI profile".into(),
                            )
                        }
                        (RoutedProvider::Codex, account_id) => {
                            (account_id.map(ToString::to_string), false)
                        }
                    };
                let user_code = request
                    .device_code
                    .then(|| UserCode::new(SCRIPTED_USER_CODE));
                sign_ins.lock().unwrap().insert(
                    request.sign_in_ref.clone(),
                    ScriptedSignIn {
                        provider: request.provider,
                        target: request.target.clone(),
                        account_id: account_id.clone(),
                        provisional,
                        project_id: request.project_id.clone(),
                        started_at: Self::now(),
                        user_code: user_code.clone(),
                    },
                );
                Ok(SignInStart::Pending {
                    open_url: Some(Self::open_url(request.provider)),
                    user_code,
                    warning: None,
                    sign_in_ref: request.sign_in_ref,
                    account_id,
                })
            })
        }

        fn sign_in_status(&self, sign_in_ref: &str) -> Result<SignInStatus, SignInError> {
            match self.sign_ins.lock().unwrap().get(sign_in_ref) {
                Some(entry) => Ok(SignInStatus::Pending {
                    open_url: None,
                    user_code: entry.user_code.clone(),
                }),
                None => Err(no_pending_sign_in()),
            }
        }

        fn submit_sign_in_code(
            &self,
            host: Arc<dyn ModelHost>,
            sign_in_ref: String,
            code: String,
        ) -> SignInFuture<Result<SubmitCodeResult, SignInError>> {
            let homes = self.clone();
            Box::pin(async move {
                host.register_secret("claude", "sign_in_code", &code);
                let mut sign_ins = homes.sign_ins.lock().unwrap();
                let Some(entry) = sign_ins
                    .get(&sign_in_ref)
                    .filter(|entry| entry.provider == RoutedProvider::Claude)
                    .cloned()
                else {
                    return Err(no_pending_sign_in());
                };
                if !code.contains('#') {
                    return Ok(SubmitCodeResult::InvalidCode {
                        message: "Invalid code. Please make sure the full code was copied."
                            .to_string(),
                    });
                }
                sign_ins.remove(&sign_in_ref);
                drop(sign_ins);
                let account_id = entry.account_id.expect("a Claude sign-in has a row");
                homes.sign_in(&account_id);
                let account = host
                    .record_claude_sign_in(
                        &account_id,
                        Some(SIGNED_IN_EMAIL.to_string()),
                        Some(SIGNED_IN_PLAN.to_string()),
                    )
                    .map_err(SignInError::Failed)?;
                host.sign_in_settled(
                    &sign_in_ref,
                    RoutedProvider::Claude,
                    SignInOutcome::Completed {
                        account_id,
                        email: Some(SIGNED_IN_EMAIL.to_string()),
                        plan: Some(SIGNED_IN_PLAN.to_string()),
                    },
                );
                Ok(SubmitCodeResult::Connected {
                    account: Box::new(account),
                })
            })
        }

        fn cancel_sign_in(&self, host: &dyn ModelHost, sign_in_ref: &str) -> bool {
            let Some(entry) = self.sign_ins.lock().unwrap().remove(sign_in_ref) else {
                return false;
            };
            if entry.provisional {
                if let Some(id) = &entry.account_id {
                    host.remove_account(id);
                }
            }
            host.sign_in_settled(
                sign_in_ref,
                entry.provider,
                SignInOutcome::Cancelled {
                    account_id: entry.account_id.filter(|_| !entry.provisional),
                },
            );
            true
        }

        fn pending_sign_ins(&self) -> Vec<PendingSignIn> {
            let mut pending: Vec<PendingSignIn> = self
                .sign_ins
                .lock()
                .unwrap()
                .iter()
                .map(|(sign_in_ref, entry)| PendingSignIn {
                    sign_in_ref: sign_in_ref.clone(),
                    provider: entry.provider,
                    account_id: entry.account_id.clone(),
                    started_at: entry.started_at,
                    open_url: None,
                    user_code: entry.user_code.clone(),
                })
                .collect();
            pending.sort_by_key(|entry| entry.started_at);
            pending
        }
    }
}
