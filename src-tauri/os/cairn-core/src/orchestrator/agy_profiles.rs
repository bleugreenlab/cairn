use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::process::Output;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use cairn_common::identity::PrincipalRef;
use cairn_common::security::sanitize::clean_failure_text;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use cairn_models::accounts::{AccountInfo, ProviderAccount, ProviderAuth, RoutedProvider};
use cairn_models::session::agy::launch::{login_identity, status_email};
use cairn_models::subscription::{
    PendingSignIn, SignInError, SignInFailureKind, SignInOutcome, SignInReason, SignInStart,
    SignInStatus, SignInTarget, SubmitCodeResult,
};
use tokio::sync::{mpsc, watch, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

use super::device_sign_ins::DeviceAccess;
use super::{account_events, Orchestrator};
use crate::backends::agy::{
    self, IsolatedFailure, IsolatedOperation, LoginError, SignInPrompt, KEYCHAIN_UNUSABLE,
};
use crate::credentials::AccountHoldKind;

const UNQUALIFIED: &str = "Isolated Antigravity profiles run only on macOS and Linux.";
const OLD_LOGIN_KEPT: &str = "Reconnect this Antigravity profile to use it again. Its previous login was not signed out; you can remove it from your Google account's page.";
// WHY: a caller that gets no link in this time reads it from the sign-in's status.
const LINK_IN_REPLY: Duration = Duration::from_secs(20);
const MAX_CODE_BYTES: usize = 8 * 1024;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(90);
const RESULT_RETENTION: Duration = Duration::from_secs(300);

#[async_trait::async_trait]
trait ProfileCli: Send + Sync {
    fn qualify(&self) -> Result<(), String>;
    fn asks_for_code(&self) -> bool;
    fn has_home(&self, id: &str) -> bool;
    async fn login(
        &self,
        orch: &Orchestrator,
        id: &str,
        prompt: &SignInPrompt,
    ) -> Result<Output, LoginError>;
    async fn initialize(&self, id: &str, writer: PrincipalRef) -> Result<(), String>;
    async fn run(
        &self,
        orch: &Orchestrator,
        id: &str,
        op: IsolatedOperation,
    ) -> Result<Output, IsolatedFailure>;
    async fn adopt(&self, id: &str) -> Result<(), IsolatedFailure>;
    async fn renew(&self, id: &str, writer: PrincipalRef, unusable: bool) -> Result<(), String>;
    async fn purge(&self, id: &str) -> Result<(), String>;
}

struct IsolatedCli;

#[async_trait::async_trait]
impl ProfileCli for IsolatedCli {
    fn qualify(&self) -> Result<(), String> {
        if agy::ISOLATED_HOMES_SUPPORTED {
            Ok(())
        } else {
            Err(UNQUALIFIED.into())
        }
    }

    fn asks_for_code(&self) -> bool {
        agy::SIGN_IN_ASKS_FOR_CODE
    }

    fn has_home(&self, id: &str) -> bool {
        agy::isolated_home_exists(id)
    }

    async fn login(
        &self,
        orch: &Orchestrator,
        id: &str,
        prompt: &SignInPrompt,
    ) -> Result<Output, LoginError> {
        agy::sign_in_isolated(orch, id, prompt).await
    }

    async fn initialize(&self, id: &str, writer: PrincipalRef) -> Result<(), String> {
        let id = id.to_string();
        blocking(move || agy::initialize_isolated_home(&id, writer)).await
    }

    async fn run(
        &self,
        orch: &Orchestrator,
        id: &str,
        op: IsolatedOperation,
    ) -> Result<Output, IsolatedFailure> {
        agy::run_isolated_operation(
            orch,
            id,
            op,
            crate::credentials::CredentialAccess::PromptAllowed,
        )
        .await
    }

    async fn adopt(&self, id: &str) -> Result<(), IsolatedFailure> {
        let id = id.to_string();
        tokio::task::spawn_blocking(move || agy::adopt_login_named_keychain(&id))
            .await
            .map_err(|_| "Antigravity profile worker stopped")?
    }

    async fn renew(&self, id: &str, writer: PrincipalRef, unusable: bool) -> Result<(), String> {
        let id = id.to_string();
        blocking(move || agy::renew_isolated_keychain(&id, writer, unusable)).await
    }

    async fn purge(&self, id: &str) -> Result<(), String> {
        let id = id.to_string();
        blocking(move || agy::finish_isolated_cleanup(&id)).await
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| "Antigravity profile worker stopped".to_string())?
}

#[derive(Default)]
pub(super) struct AgyProfiles {
    operations: Arc<tokio::sync::Mutex<()>>,
    leases: Mutex<HashMap<String, Weak<RwLock<()>>>>,
    attempts: Mutex<HashMap<String, Attempt>>,
    pending_removals: Mutex<Option<HashSet<String>>>,
    deletions: RwLock<()>,
}

struct Attempt {
    pending: PendingSignIn,
    expected_email: Option<String>,
    cancel: watch::Sender<bool>,
    publishing: bool,
    link: watch::Receiver<Option<String>>,
    code: mpsc::Sender<String>,
    result: Option<Result<SignInStatus, SignInError>>,
}

impl AgyProfiles {
    fn lease(&self, id: &str) -> Arc<RwLock<()>> {
        let mut leases = self.leases.lock().unwrap();
        leases.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = leases.get(id).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(RwLock::new(()));
        leases.insert(id.to_string(), Arc::downgrade(&lock));
        lock
    }
}

#[derive(Debug)]
enum Failure {
    Cancelled,
    DeviceLeft(String),
    Failed(SignInFailureKind, String),
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self::Failed(SignInFailureKind::Other, message)
    }
}

impl From<LoginError> for Failure {
    fn from(error: LoginError) -> Self {
        match error {
            LoginError::TimedOut(message) => {
                Self::Failed(SignInFailureKind::Timeout, message.into())
            }
            LoginError::CodeRefused => Self::Failed(
                SignInFailureKind::InvalidCode,
                "Antigravity could not sign in with that code. Start the sign-in again to get a new link.".into(),
            ),
            LoginError::Failed(message) => message.into(),
        }
    }
}

struct SignInRun<'a> {
    cli: &'a dyn ProfileCli,
    reference: &'a str,
    prompt: &'a SignInPrompt,
    cancelled: &'a watch::Receiver<bool>,
}

impl From<IsolatedFailure> for Failure {
    fn from(failure: IsolatedFailure) -> Self {
        failure.to_string().into()
    }
}

async fn sign_out(orch: &Orchestrator, cli: &dyn ProfileCli, id: &str) -> Result<bool, String> {
    match cli.run(orch, id, IsolatedOperation::Logout).await {
        Ok(output) if output.status.success() => Ok(true),
        Ok(_) => Err("Antigravity could not sign this account out; try again".into()),
        Err(IsolatedFailure::Unavailable(message) | IsolatedFailure::Failed(message)) => {
            Err(message)
        }
        Err(IsolatedFailure::KeychainUnusable) => {
            log::warn!("Antigravity profile {id} was not signed out: {KEYCHAIN_UNUSABLE}");
            Ok(false)
        }
    }
}

async fn cancellable<T>(
    cancel: &watch::Receiver<bool>,
    future: impl Future<Output = T>,
) -> Result<T, Failure> {
    let mut cancel = cancel.clone();
    tokio::select! {
        biased;
        _ = cancel.wait_for(|cancelled| *cancelled) => Err(Failure::Cancelled),
        result = future => Ok(result),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommandAccount {
    Shared,
    Separate,
    Unknown,
}

struct CommandHost<'a> {
    colocated: bool,
    machine: Option<&'a str>,
    account: Option<u32>,
}

fn judge_command_account<'a>(
    hosts: impl Iterator<Item = CommandHost<'a>>,
    this_machine: &str,
    own_account: Option<u32>,
) -> CommandAccount {
    let mut unknown = false;
    for host in hosts {
        if host.colocated {
            return CommandAccount::Shared;
        }
        if host
            .machine
            .is_some_and(|machine| machine.trim() != this_machine)
        {
            continue;
        }
        match (host.machine, host.account, own_account) {
            (Some(_), Some(account), Some(own)) if account == own => return CommandAccount::Shared,
            (Some(_), Some(_), Some(_)) => {}
            _ => unknown = true,
        }
    }
    if unknown {
        CommandAccount::Unknown
    } else {
        CommandAccount::Separate
    }
}

fn own_account() -> Option<u32> {
    #[cfg(unix)]
    {
        Some(unsafe { libc::geteuid() })
    }
    #[cfg(not(unix))]
    {
        None
    }
}

fn verified_login(login: Output, status: Output) -> Result<(String, Option<String>), Failure> {
    let login_text = String::from_utf8_lossy(&login.stdout);
    let (email, plan) = login_identity(login.status.success(), &login_text)?;
    let verified = status_email(
        status.status.success(),
        &String::from_utf8_lossy(&status.stdout),
    )?;
    if email != verified {
        return Err(Failure::Failed(
            SignInFailureKind::WrongAccount,
            "Antigravity reported inconsistent sign-in identities".into(),
        ));
    }
    Ok((email, plan.map(str::to_string)))
}

impl Orchestrator {
    fn agy_account(&self, id: &str) -> Option<ProviderAccount<crate::credentials::SecretRef>> {
        self.provider_metadata()
            .ok()
            .flatten()?
            .accounts
            .iter()
            .find(|account| {
                account.id == id && matches!(account.auth, ProviderAuth::AgyProfile { .. })
            })
            .cloned()
    }

    pub fn agy_profiles_available(&self) -> bool {
        IsolatedCli.qualify().is_ok()
    }

    pub(super) fn agy_profile_removal_pending(&self, id: &str) -> bool {
        self.agy_profiles
            .pending_removals
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|pending| pending.contains(id))
    }

    pub(crate) fn try_acquire_agy_profile(
        &self,
        id: &str,
    ) -> Result<OwnedRwLockReadGuard<()>, String> {
        IsolatedCli.qualify()?;
        self.acquire_agy_profile(id)
    }

    pub(crate) fn agy_deletions(&self) -> &RwLock<()> {
        &self.agy_profiles.deletions
    }

    pub(super) fn agy_profile_homes(&self) -> Vec<(String, std::path::PathBuf)> {
        let accounts = self
            .provider_metadata()
            .ok()
            .flatten()
            .map(|metadata| metadata.store.accounts);
        accounts
            .unwrap_or_default()
            .into_iter()
            .filter(|account| matches!(account.auth, ProviderAuth::AgyProfile { .. }))
            .filter_map(|account| {
                let home = cairn_common::paths::resolve_agy_profile_home(&account.id).ok()?;
                Some((account.id, home))
            })
            .collect()
    }

    // WHY: unlike a session's lease, this one is granted to an account that needs a new sign-in.
    pub(super) fn lease_agy_profile_files(
        &self,
        id: &str,
    ) -> Result<OwnedRwLockReadGuard<()>, String> {
        let guard = self
            .agy_profiles
            .lease(id)
            .try_read_owned()
            .map_err(|_| "Antigravity profile is undergoing maintenance".to_string())?;
        if !self.agy_routing_recovered() {
            return Err("Antigravity profile recovery is not ready".into());
        }
        if self.agy_profile_removal_pending(id) {
            return Err("Antigravity profile removal is pending".into());
        }
        Ok(guard)
    }

    pub(super) fn agy_routing_recovered(&self) -> bool {
        self.agy_profiles.pending_removals.lock().unwrap().is_some()
    }

    pub(super) fn acquire_agy_profile(&self, id: &str) -> Result<OwnedRwLockReadGuard<()>, String> {
        let guard = self
            .agy_profiles
            .lease(id)
            .try_read_owned()
            .map_err(|_| "Antigravity profile is undergoing maintenance".to_string())?;
        {
            let pending = self.agy_profiles.pending_removals.lock().unwrap();
            let pending = pending
                .as_ref()
                .ok_or("Antigravity profile recovery is not ready")?;
            if pending.contains(id) {
                return Err("Antigravity profile removal is pending".into());
            }
        }
        let account = self
            .agy_account(id)
            .ok_or("Antigravity profile is unavailable")?;
        if account.signed_in_elsewhere() {
            return Err(
                "This Antigravity account is signed in on another machine; sign in here to use it"
                    .into(),
            );
        }
        if account
            .hold()
            .is_some_and(|hold| hold.kind == AccountHoldKind::SignInExpired)
        {
            return Err("Antigravity profile must be reconnected".into());
        }
        Ok(guard)
    }

    #[doc(hidden)]
    pub async fn drain_agy_profile(&self, id: &str) -> Result<OwnedRwLockWriteGuard<()>, String> {
        let writer = self.agy_profiles.lease(id).write_owned();
        tokio::pin!(writer);
        tokio::time::timeout(DRAIN_TIMEOUT, async {
            let mut retry = tokio::time::interval(Duration::from_millis(250));
            loop {
                tokio::select! {
                    biased;
                    guard = &mut writer => break guard,
                    _ = retry.tick() => self.retire_idle_agy_profile_processes(id),
                }
            }
        })
        .await
        .map_err(|_| "Antigravity profile is still in use; retry when active work finishes".into())
    }

    pub(super) async fn start_agy_sign_in(
        &self,
        sign_in_ref: String,
        target: SignInTarget,
        project_id: Option<String>,
        initiator: account_events::SignInInitiator,
    ) -> Result<SignInStart, SignInError> {
        self.start_agy_sign_in_with(
            Arc::new(IsolatedCli),
            sign_in_ref,
            target,
            project_id,
            initiator,
        )
        .await
    }

    async fn start_agy_sign_in_with(
        &self,
        cli: Arc<dyn ProfileCli>,
        sign_in_ref: String,
        target: SignInTarget,
        project_id: Option<String>,
        initiator: account_events::SignInInitiator,
    ) -> Result<SignInStart, SignInError> {
        cli.qualify().map_err(SignInError::Failed)?;
        if project_id.is_some() {
            return Err(SignInError::BadRequest(
                "Antigravity profiles are host-local, not project accounts".into(),
            ));
        }
        let operation = self
            .agy_profiles
            .operations
            .clone()
            .try_lock_owned()
            .map_err(|_| {
                SignInError::Failed("Another Antigravity account operation is in progress".into())
            })?;
        let id = target
            .account_id()
            .map(str::to_string)
            .unwrap_or_else(|| format!("acc_{}", uuid::Uuid::new_v4()));
        let expected_email = if target.account_id().is_some() {
            Some(self.agy_account(&id).and_then(|a| a.email).ok_or_else(|| {
                SignInError::BadRequest("Antigravity profile does not exist".into())
            })?)
        } else {
            None
        };
        if self
            .agy_phase(&id)
            .await
            .map_err(SignInError::Failed)?
            .is_some()
        {
            return Err(SignInError::Failed(
                "Finish pending Antigravity profile cleanup first".into(),
            ));
        }
        let writer = initiator
            .principal()
            .cloned()
            .unwrap_or_else(|| PrincipalRef::Machine {
                device_id: self.anon_device_manager.device_id(),
            });
        account_events::append_started(
            &self.db.local,
            &sign_in_ref,
            RoutedProvider::Agy,
            target.account_id(),
            &initiator,
            chrono::Utc::now().timestamp(),
        )
        .await
        .map_err(SignInError::Failed)?;
        let (cancel, cancelled) = watch::channel(false);
        let (link, shown_link) = watch::channel(None);
        let (code, entered_code) = mpsc::channel(1);
        let prompt = SignInPrompt {
            link,
            code: tokio::sync::Mutex::new(entered_code),
        };
        let asks_for_code = cli.asks_for_code();
        self.agy_profiles.attempts.lock().unwrap().insert(
            sign_in_ref.clone(),
            Attempt {
                pending: PendingSignIn {
                    sign_in_ref: sign_in_ref.clone(),
                    provider: RoutedProvider::Agy,
                    account_id: Some(id.clone()),
                    started_at: chrono::Utc::now().timestamp(),
                    open_url: None,
                    user_code: None,
                },
                expected_email,
                cancel,
                publishing: false,
                link: shown_link.clone(),
                code,
                result: None,
            },
        );

        let orch = self.clone();
        let reference = sign_in_ref.clone();
        let pending_id = id.clone();
        cairn_common::task::spawn(async move {
            let existing = target.account_id().is_some();
            let run = SignInRun {
                cli: &*cli,
                reference: &reference,
                prompt: &prompt,
                cancelled: &cancelled,
            };
            let result = if existing {
                orch.agy_reconnect(&run, &id, writer).await
            } else {
                orch.agy_register(&run, &id, writer).await
            };
            let account_id = orch
                .agy_profiles
                .attempts
                .lock()
                .unwrap()
                .get(&reference)
                .and_then(|attempt| attempt.pending.account_id.clone());
            if result.is_ok() {
                orch.reconcile_subscription_periods();
            }
            let (outcome, status) = match result {
                Ok(account) => {
                    let profile = orch.agy_account(&account.id);
                    (
                        SignInOutcome::Completed {
                            account_id: account.id.clone(),
                            email: profile.as_ref().and_then(|profile| profile.email.clone()),
                            plan: profile.and_then(|profile| profile.plan),
                        },
                        Ok(SignInStatus::Connected {
                            account: Box::new(account),
                        }),
                    )
                }
                Err(Failure::Cancelled) => (
                    SignInOutcome::Cancelled { account_id },
                    Err(SignInError::Failed("Antigravity sign-in cancelled".into())),
                ),
                Err(Failure::DeviceLeft(message)) => (
                    SignInOutcome::Failed {
                        kind: SignInFailureKind::Abandoned,
                        account_id,
                        reason: SignInReason::cairn(message.clone()),
                    },
                    Err(SignInError::Failed(message)),
                ),
                Err(Failure::Failed(kind, message)) => (
                    SignInOutcome::Failed {
                        kind,
                        account_id,
                        reason: SignInReason::cairn(message.clone()),
                    },
                    Err(SignInError::Failed(message)),
                ),
            };
            if let Err(error) = account_events::append_settled(
                &orch.db.local,
                &reference,
                RoutedProvider::Agy,
                &outcome,
                chrono::Utc::now().timestamp(),
            )
            .await
            {
                log::warn!("{error}");
            } else if matches!(&outcome, SignInOutcome::Completed { account_id, .. } if !existing && account_id == &id)
            {
                if let Err(error) = orch.forget_agy_operation(&id).await {
                    log::warn!("{error}");
                }
            }
            if let Some(attempt) = orch
                .agy_profiles
                .attempts
                .lock()
                .unwrap()
                .get_mut(&reference)
            {
                attempt.result = Some(status);
            }
            // WHY: after the result, because closing the link ends the start call's wait for it.
            drop(prompt);
            drop(operation);
            tokio::time::sleep(RESULT_RETENTION).await;
            orch.agy_profiles
                .attempts
                .lock()
                .unwrap()
                .remove(&reference);
        });
        let open_url = if asks_for_code {
            let mut link = shown_link;
            let shown = tokio::time::timeout(LINK_IN_REPLY, link.wait_for(Option::is_some))
                .await
                .ok()
                .and_then(|shown| shown.ok().and_then(|link| link.clone()));
            if shown.is_none() {
                let failure = self
                    .agy_profiles
                    .attempts
                    .lock()
                    .unwrap()
                    .get(&sign_in_ref)
                    .and_then(|attempt| attempt.result.clone()?.err());
                if let Some(failure) = failure {
                    return Err(failure);
                }
            }
            shown
        } else {
            None
        };
        Ok(SignInStart::Pending {
            sign_in_ref,
            account_id: Some(pending_id),
            open_url,
            user_code: None,
            warning: self.agy_login_warning().map(str::to_string),
        })
    }

    pub fn provider_sign_in_status(&self, reference: &str) -> Result<SignInStatus, SignInError> {
        if let Some(attempt) = self.agy_profiles.attempts.lock().unwrap().get(reference) {
            let open_url = attempt.link.borrow().clone();
            return attempt
                .result
                .clone()
                .unwrap_or_else(|| match &attempt.expected_email {
                    Some(email) => Ok(SignInStatus::Reconnecting {
                        email: email.clone(),
                        open_url,
                    }),
                    None => Ok(SignInStatus::Pending {
                        open_url,
                        user_code: None,
                    }),
                });
        }
        self.subscriptions.sign_in_status(reference)
    }

    pub async fn submit_provider_sign_in_code(
        &self,
        reference: String,
        code: String,
    ) -> Result<SubmitCodeResult, SignInError> {
        let sent = {
            let attempts = self.agy_profiles.attempts.lock().unwrap();
            attempts.get(&reference).map(|attempt| {
                let code = code.trim();
                if code.is_empty()
                    || code.len() > MAX_CODE_BYTES
                    || code.chars().any(char::is_control)
                {
                    return Ok(Some(
                        "Paste the whole code from the page, on one line.".to_string(),
                    ));
                }
                if attempt.result.is_some() {
                    return Ok(None);
                }
                // WHY: registered before agy sees it, so any echo of it is scrubbed.
                crate::security::broker::backend::register_injected(
                    agy::AGY_BACKEND_KEY,
                    &format!("sign-in/{reference}/code"),
                    code,
                );
                if attempt.link.borrow().is_none() || attempt.code.try_send(code.into()).is_err() {
                    return Err(SignInError::BadRequest(
                        "This Antigravity sign-in is not waiting for a code".into(),
                    ));
                }
                Ok(None)
            })
        };
        let Some(sent) = sent else {
            return self
                .subscriptions
                .submit_sign_in_code(Arc::new(self.clone()), reference, code)
                .await;
        };
        if let Some(message) = sent? {
            return Ok(SubmitCodeResult::InvalidCode { message });
        }
        loop {
            match self.provider_sign_in_status(&reference)? {
                SignInStatus::Connected { account } => {
                    return Ok(SubmitCodeResult::Connected { account })
                }
                SignInStatus::Pending { .. } | SignInStatus::Reconnecting { .. } => {
                    tokio::time::sleep(Duration::from_millis(100)).await
                }
            }
        }
    }

    pub fn agy_sign_in_asks_for_code(&self) -> bool {
        agy::SIGN_IN_ASKS_FOR_CODE
    }

    pub fn agy_login_warning(&self) -> Option<&'static str> {
        if !agy::SIGN_IN_ASKS_FOR_CODE {
            return None;
        }
        match self.command_account() {
            CommandAccount::Separate => None,
            CommandAccount::Shared => Some(
                "Commands that agents run on this machine use the same account as Cairn, so they can read this sign-in.",
            ),
            CommandAccount::Unknown => Some(
                "Cairn cannot tell whether commands that agents run on this machine can read this sign-in.",
            ),
        }
    }

    fn command_account(&self) -> CommandAccount {
        use cairn_fleet::handle::CoreFleetInternal2;

        // WHY: the supervised executor runs as this process's account even while its link is down.
        if self.fleet.colocated_substrate().is_some() {
            return CommandAccount::Shared;
        }
        let Some(this_machine) = cairn_models::accounts::crypto::read_machine_id() else {
            return CommandAccount::Unknown;
        };
        let enrolled =
            crate::config::settings::load_fleet(&self.config_dir).enrolled_host_identities();
        let connections = self.fleet.lock_connections();
        judge_command_account(
            connections.iter().map(|(id, entry)| CommandHost {
                colocated: entry.colocated,
                machine: enrolled.get(id).map(String::as_str),
                account: entry
                    .health
                    .host
                    .shared_memory
                    .as_ref()
                    .and_then(|observation| observation.account_uid),
            }),
            &this_machine,
            own_account(),
        )
    }

    pub fn cancel_provider_sign_in(&self, reference: &str) -> bool {
        if let Some(attempt) = self.agy_profiles.attempts.lock().unwrap().get(reference) {
            return attempt.result.is_none()
                && !attempt.publishing
                && attempt.cancel.send(true).is_ok();
        }
        self.subscriptions.cancel_sign_in(self, reference)
    }

    pub fn pending_provider_sign_ins(&self) -> Vec<PendingSignIn> {
        let mut pending = self.subscriptions.pending_sign_ins();
        pending.extend(
            self.agy_profiles
                .attempts
                .lock()
                .unwrap()
                .values()
                .filter(|attempt| attempt.result.is_none())
                .map(|attempt| PendingSignIn {
                    open_url: attempt.link.borrow().clone(),
                    ..attempt.pending.clone()
                }),
        );
        pending
    }

    fn begin_agy_publish(&self, reference: &str) -> Result<(), Failure> {
        let mut attempts = self.agy_profiles.attempts.lock().unwrap();
        let attempt = attempts.get_mut(reference).ok_or(Failure::Cancelled)?;
        if *attempt.cancel.borrow() {
            return Err(Failure::Cancelled);
        }
        attempt.publishing = true;
        Ok(())
    }

    async fn agy_register(
        &self,
        run: &SignInRun<'_>,
        id: &str,
        writer: PrincipalRef,
    ) -> Result<AccountInfo, Failure> {
        let SignInRun {
            cli,
            reference,
            cancelled,
            ..
        } = *run;
        self.set_agy_phase(id, Some(reference), "staging").await?;
        let result = async {
            cli.initialize(id, writer.clone()).await?;
            if *cancelled.borrow() {
                return Err(Failure::Cancelled);
            }
            self.set_agy_phase(id, Some(reference), "staging_login")
                .await?;
            let (email, plan, _access) = self.agy_login(run, id).await?;
            let found = self.edit_agy_store(|store| {
                if let Some(existing) = store.agy_account_by_email(&email) {
                    Ok(Err(existing.id.clone()))
                } else {
                    self.begin_agy_publish(reference)
                        .map_err(|_| "Antigravity sign-in cancelled")?;
                    store
                        .register_agy_profile(
                            id.to_string(),
                            &email,
                            plan,
                            chrono::Utc::now().timestamp(),
                        )
                        .map(Ok)
                }
            })?;
            Ok(found)
        }
        .await;
        let result = match result {
            Err(_) if *cancelled.borrow() => Err(Failure::Cancelled),
            result => result,
        };

        match result {
            Ok(Ok(account)) => {
                self.emit_config_changed();
                Ok(account)
            }
            other => {
                let cleaned = self.agy_discard_staging(cli, id, reference).await;
                let existing = match (other, cleaned) {
                    (Err(failure), cleaned) => {
                        if let Err(error) = cleaned {
                            log::warn!(
                                "Antigravity cleanup after a failed sign-in is still pending: {:?}",
                                clean_failure_text(&error)
                            );
                        }
                        return Err(failure);
                    }
                    (Ok(_), Err(error)) => return Err(error.into()),
                    (Ok(found), Ok(())) => found.expect_err("a registered profile returned above"),
                };
                let email = self
                    .agy_account(&existing)
                    .and_then(|account| account.email)
                    .ok_or("The matching Antigravity account is no longer available".to_string())?;
                // WHY: with a pasted code, reconnecting here would ask for a second sign-in
                // right after a successful one, with no sign of why.
                if cli.asks_for_code() {
                    return Err(Failure::Failed(
                        SignInFailureKind::WrongAccount,
                        format!("{email} is already in this list. Use its own sign-in button instead; nothing was changed."),
                    ));
                }
                if let Some(attempt) = self
                    .agy_profiles
                    .attempts
                    .lock()
                    .unwrap()
                    .get_mut(reference)
                {
                    attempt.pending.account_id = Some(existing.clone());
                    attempt.expected_email = Some(email);
                }
                self.agy_reconnect(run, &existing, writer).await
            }
        }
    }

    async fn agy_discard_staging(
        &self,
        cli: &dyn ProfileCli,
        id: &str,
        reference: &str,
    ) -> Result<(), String> {
        let phase = self
            .agy_phase(id)
            .await?
            .ok_or("Missing staging operation")?;
        self.agy_cleanup(cli, id, Some(reference), &phase).await
    }

    async fn agy_login(
        &self,
        run: &SignInRun<'_>,
        id: &str,
    ) -> Result<(String, Option<String>, Option<DeviceAccess>), Failure> {
        let SignInRun {
            cli,
            reference,
            cancelled,
            ..
        } = *run;
        let login = cancellable(cancelled, cli.login(self, id, run.prompt)).await??;
        let status = cancellable(cancelled, cli.run(self, id, IsolatedOperation::Status)).await??;
        if *cancelled.borrow() {
            return Err(Failure::Cancelled);
        }
        let (email, plan) = verified_login(login, status)?;
        let access = self
            .sign_in_device_may_finish(reference)
            .await
            .map_err(Failure::DeviceLeft)?;
        Ok((email, plan, access))
    }

    async fn agy_reconnect(
        &self,
        run: &SignInRun<'_>,
        id: &str,
        writer: PrincipalRef,
    ) -> Result<AccountInfo, Failure> {
        let SignInRun {
            cli,
            reference,
            cancelled,
            ..
        } = *run;
        if self.agy_phase(id).await?.is_some() {
            return Err("Finish pending Antigravity profile cleanup first"
                .to_string()
                .into());
        }
        let account = self
            .agy_account(id)
            .ok_or("Antigravity profile does not exist".to_string())?;
        let elsewhere = account.signed_in_elsewhere();
        let expected = account
            .email
            .ok_or("Antigravity profile does not have a verified email".to_string())?;
        let _lease = cancellable(cancelled, self.drain_agy_profile(id)).await??;
        let unusable = self.agy_keychain_is_unusable(id);
        let had_home = cli.has_home(id);
        // WHY: an account signed in elsewhere is already out of routing here, and a saved
        // hold would follow the store back to the machine where it still works.
        if !elsewhere && !unusable {
            self.disable_agy_profile(id, "Reconnect this Antigravity profile to use it again")?;
        }
        let signed_out = if unusable {
            false
        } else if !had_home {
            true
        } else {
            cancellable(cancelled, sign_out(self, cli, id)).await??
        };
        if !elsewhere && !signed_out {
            self.disable_agy_profile(id, KEYCHAIN_UNUSABLE)?;
        }
        self.clear_provider_account_usage_snapshot("agy", id);
        if !had_home {
            if let Err(error) = cli.initialize(id, writer).await {
                // WHY: a half-made home has nothing to sign out of, so the next attempt could
                // not get past the sign-out.
                if let Err(left) = cli.purge(id).await {
                    log::warn!("Could not remove an unfinished Antigravity home: {left}");
                }
                return Err(error.into());
            }
        } else {
            cli.renew(id, writer, !signed_out).await?;
        }
        if !elsewhere && !signed_out {
            self.disable_agy_profile(id, OLD_LOGIN_KEPT)?;
        }
        let login = match self.agy_login(run, id).await {
            // WHY: claimed here, so a cancel that arrives after the login is still signed out below.
            Ok((email, plan, access)) if expected.trim().to_lowercase() == email => {
                self.begin_agy_publish(reference).map(|()| (plan, access))
            }
            Ok(_) => Err(Failure::Failed(
                SignInFailureKind::WrongAccount,
                format!("Sign in as {expected}; a different Antigravity identity was not accepted"),
            )),
            Err(error) => Err(error),
        };
        if login.is_err()
            && (cli.asks_for_code()
                || matches!(
                    &login,
                    Err(Failure::Failed(SignInFailureKind::WrongAccount, _)
                        | Failure::DeviceLeft(_)
                        | Failure::Cancelled)
                ))
        {
            match cli.run(self, id, IsolatedOperation::Logout).await {
                Ok(output) if output.status.success() => {}
                _ => log::warn!("Antigravity could not sign out after a failed sign-in"),
            }
        }
        let (plan, _access) = login?;
        let info = self.edit_agy_store(|store| {
            let account = store
                .accounts
                .iter_mut()
                .find(|account| {
                    account.id == id && matches!(account.auth, ProviderAuth::AgyProfile { .. })
                })
                .ok_or("Antigravity profile no longer exists")?;
            if let Some(plan) = plan
                .as_deref()
                .and_then(cairn_models::types::subscription::recognized_agy_plan)
            {
                account.plan = Some(plan.to_string());
            }
            account.health = None;
            account.auth = ProviderAuth::AgyProfile {
                host_id: cairn_models::accounts::crypto::machine_marker(
                    &cairn_models::accounts::crypto::get_machine_id(),
                ),
            };
            store.clear_stale_plan_choices();
            store
                .accounts
                .iter()
                .find(|account| account.id == id)
                .map(|account| store.account_info(account))
                .ok_or_else(|| "Antigravity profile no longer exists".to_string())
        })?;
        self.emit_config_changed();
        Ok(info)
    }

    pub async fn remove_provider_account(&self, id: &str) -> Result<(), String> {
        if self.agy_account(id).is_none() {
            return self.remove_account(id);
        }
        let orch = self.clone();
        let id = id.to_string();
        cairn_common::task::spawn(async move { orch.remove_agy_profile(&IsolatedCli, &id).await })
            .await
            .map_err(|_| "Antigravity removal worker stopped".to_string())?
    }

    async fn remove_agy_profile(&self, cli: &dyn ProfileCli, id: &str) -> Result<(), String> {
        self.provider_metadata()?;
        cli.qualify()?;
        let _operation = self
            .agy_profiles
            .operations
            .try_lock()
            .map_err(|_| "Another Antigravity account operation is in progress")?;
        let phase = self.journal_agy_removal(id).await?;
        self.agy_cleanup(cli, id, None, &phase).await
    }

    async fn journal_agy_removal(&self, id: &str) -> Result<String, String> {
        let phase = self.agy_phase(id).await?;
        if phase
            .as_deref()
            .is_some_and(|phase| !matches!(phase, "remove_logout" | "purge"))
        {
            return Err("Unexpected Antigravity profile operation".into());
        }
        if phase.is_none() && self.agy_account(id).is_none() {
            return Err("Antigravity profile does not exist".into());
        }
        if let Some(pending) = self.agy_profiles.pending_removals.lock().unwrap().as_mut() {
            pending.insert(id.to_string());
        }
        if let Some(phase) = phase {
            return Ok(phase);
        }
        let phase = if self.agy_keychain_is_unusable(id) {
            "purge"
        } else {
            "remove_logout"
        };
        if let Err(error) = self.set_agy_phase(id, None, phase).await {
            if matches!(self.agy_phase(id).await, Ok(None)) {
                self.clear_agy_removal_fence(id);
            }
            return Err(error);
        }
        Ok(phase.to_string())
    }

    #[doc(hidden)]
    pub async fn recover_agy_profiles(&self) -> Result<(), String> {
        self.recover_agy_profiles_with(&IsolatedCli).await
    }

    async fn recover_agy_profiles_with(&self, cli: &dyn ProfileCli) -> Result<(), String> {
        self.provider_metadata()?;
        let _operation = self.agy_profiles.operations.lock().await;
        let pending = self
            .db
            .local
            .query_all(
                "SELECT account_id, sign_in_ref, phase FROM agy_profile_operations",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.text(2)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        let qualified = cli.qualify().is_ok();
        if qualified {
            self.adopt_login_named_keychains(cli).await;
        }

        *self.agy_profiles.pending_removals.lock().unwrap() = Some(
            pending
                .iter()
                .filter(|(_, reference, _)| reference.is_none())
                .map(|(id, _, _)| id.clone())
                .collect(),
        );

        for (id, reference, phase) in pending {
            let account = self.agy_account(&id);
            if let (Some(reference), Some(account)) = (reference.as_deref(), account) {
                self.settle_abandoned_agy_sign_in(
                    reference,
                    SignInOutcome::Completed {
                        account_id: account.id,
                        email: account.email,
                        plan: account.plan,
                    },
                )
                .await?;
                self.forget_agy_operation(&id).await?;
            } else if qualified {
                if let Err(error) = self
                    .agy_cleanup(cli, &id, reference.as_deref(), &phase)
                    .await
                {
                    log::warn!("Antigravity profile cleanup is still pending: {error}");
                }
            } else if reference.is_none() {
                self.disable_agy_profile_for_removal(&id)?;
            }
        }
        let unsettled = self
            .db
            .local
            .query_all(
                "SELECT start.sign_in_ref, start.account_id FROM account_credential_events start
             WHERE start.provider = 'agy' AND start.kind = 'sign_in_started'
               AND NOT EXISTS (SELECT 1 FROM account_credential_events done
                   WHERE done.sign_in_ref = start.sign_in_ref AND done.kind <> 'sign_in_started')",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        for (reference, account_id) in unsettled {
            self.settle_abandoned_agy_sign_in(
                &reference,
                SignInOutcome::Failed {
                    kind: SignInFailureKind::Abandoned,
                    account_id,
                    reason: SignInReason::cairn("Cairn stopped before the sign-in finished."),
                },
            )
            .await?;
        }
        Ok(())
    }

    // WHY: profiles cannot be leased until recovery publishes pending removals, so no agy
    // process can hold a keychain while it is renamed here.
    async fn adopt_login_named_keychains(&self, cli: &dyn ProfileCli) {
        let ids: Vec<String> = self
            .provider_metadata()
            .ok()
            .flatten()
            .map(|metadata| metadata.store.accounts)
            .unwrap_or_default()
            .into_iter()
            .filter(|account| {
                matches!(account.auth, ProviderAuth::AgyProfile { .. })
                    && !account.signed_in_elsewhere()
            })
            .map(|account| account.id)
            .collect();
        for id in ids {
            let adopted = match self.drain_agy_profile(&id).await {
                Ok(_lease) => cli.adopt(&id).await,
                Err(error) => Err(error.into()),
            };
            match adopted {
                Ok(()) => {}
                Err(IsolatedFailure::KeychainUnusable) => {
                    self.hold_agy_profile_with_unusable_keychain(&id)
                }
                Err(IsolatedFailure::Unavailable(error) | IsolatedFailure::Failed(error)) => {
                    log::warn!("Could not prepare Antigravity profile {id}: {error}")
                }
            }
        }
    }

    // WHY: a hold on an account signed in elsewhere describes that machine's keychain, not a
    // home here.
    fn agy_keychain_is_unusable(&self, id: &str) -> bool {
        self.agy_account(id)
            .filter(|account| !account.signed_in_elsewhere())
            .and_then(|account| account.health?.held)
            .is_some_and(|held| {
                held.kind == AccountHoldKind::SignInExpired && held.detail == KEYCHAIN_UNUSABLE
            })
    }

    pub(crate) fn hold_agy_profile_with_unusable_keychain(&self, id: &str) {
        log::warn!("Antigravity profile {id} is on hold: {KEYCHAIN_UNUSABLE}");
        if let Err(error) = self.disable_agy_profile(id, KEYCHAIN_UNUSABLE) {
            log::warn!("Could not hold Antigravity profile {id}: {error}");
        }
    }

    async fn settle_abandoned_agy_sign_in(
        &self,
        reference: &str,
        outcome: SignInOutcome,
    ) -> Result<(), String> {
        let settled = self
            .db
            .local
            .query_opt_i64(
                "SELECT 1 FROM account_credential_events WHERE sign_in_ref = ?1
             AND kind <> 'sign_in_started'",
                (reference.to_string(),),
            )
            .await
            .map_err(|error| error.to_string())?;
        if settled.is_none() {
            account_events::append_settled(
                &self.db.local,
                reference,
                RoutedProvider::Agy,
                &outcome,
                chrono::Utc::now().timestamp(),
            )
            .await?;
        }
        Ok(())
    }

    async fn agy_cleanup(
        &self,
        cli: &dyn ProfileCli,
        id: &str,
        staging: Option<&str>,
        phase: &str,
    ) -> Result<(), String> {
        if cairn_common::paths::parse_agy_account_id(id).is_none() {
            return Err("Invalid Antigravity profile ID".into());
        }
        let unusable = self.agy_keychain_is_unusable(id);
        if unusable && phase == "remove_logout" {
            self.set_agy_phase(id, staging, "purge").await?;
        }
        if staging.is_none() {
            self.disable_agy_profile_for_removal(id)?;
        }
        let _lease = self.drain_agy_profile(id).await?;
        if staging.is_some() && self.agy_account(id).is_some() {
            return Err("Refusing to clean up a published Antigravity home as staging".into());
        }
        if !unusable && matches!(phase, "staging_login" | "remove_logout") && cli.has_home(id) {
            sign_out(self, cli, id).await?;
        }
        self.set_agy_phase(id, staging, "purge").await?;
        cli.purge(id).await?;
        self.clear_provider_account_usage_snapshot("agy", id);
        if staging.is_none() && self.agy_account(id).is_some() {
            self.edit_agy_store(|store| store.remove_account(id))?;
            self.reconcile_subscription_periods();
            self.emit_config_changed();
        }
        self.forget_agy_operation(id).await?;
        if staging.is_none() {
            self.clear_agy_removal_fence(id);
        }
        Ok(())
    }

    fn clear_agy_removal_fence(&self, id: &str) {
        if let Some(pending) = self.agy_profiles.pending_removals.lock().unwrap().as_mut() {
            pending.remove(id);
        }
    }

    fn disable_agy_profile_for_removal(&self, id: &str) -> Result<(), String> {
        if self.agy_account(id).is_some() {
            self.disable_agy_profile(id, "Antigravity profile removal is pending")?;
        }
        Ok(())
    }

    fn disable_agy_profile(&self, id: &str, detail: &str) -> Result<(), String> {
        if self.agy_account(id).is_none() {
            return Err("Antigravity profile does not exist".into());
        }
        self.edit_agy_store(|store| {
            store.hold_account(
                id,
                AccountHoldKind::SignInExpired,
                detail.to_string(),
                chrono::Utc::now().timestamp(),
            )
        })?;
        self.emit_config_changed();
        Ok(())
    }

    fn edit_agy_store<T>(
        &self,
        edit: impl FnOnce(&mut crate::credentials::ProviderMetadata) -> Result<T, String>,
    ) -> Result<T, String> {
        self.edit_provider_metadata(|metadata| edit(metadata).map(|result| (result, true)))
    }

    async fn agy_phase(&self, id: &str) -> Result<Option<String>, String> {
        self.db
            .local
            .query_opt_text(
                "SELECT phase FROM agy_profile_operations WHERE account_id = ?1",
                (id.to_string(),),
            )
            .await
            .map_err(|error| error.to_string())
    }

    async fn set_agy_phase(
        &self,
        id: &str,
        reference: Option<&str>,
        phase: &str,
    ) -> Result<(), String> {
        self.db.local.execute(
            "INSERT INTO agy_profile_operations (account_id, sign_in_ref, phase) VALUES (?1, ?2, ?3)
             ON CONFLICT(account_id) DO UPDATE SET phase = excluded.phase",
            params![id, reference, phase],
        ).await.map(|_| ()).map_err(|error| error.to_string())
    }

    async fn forget_agy_operation(&self, id: &str) -> Result<(), String> {
        self.db
            .local
            .execute(
                "DELETE FROM agy_profile_operations WHERE account_id = ?1",
                (id.to_string(),),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing;
