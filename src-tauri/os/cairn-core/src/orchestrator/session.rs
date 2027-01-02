use crate::agent_process::stream::TranscriptEvent;
use crate::backends::{self, SessionConfig, SessionStart};
use crate::models::Model;
use cairn_core_base::identity::CredentialStoreExt;
use cairn_models::wire::claude_stream::ClaudeEvent;
use cairn_session::agent_process::stream::TranscriptJson;

use cairn_common::ids;
use cairn_core_base::storage::{run_db_blocking, DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};

use super::Orchestrator;

#[doc(hidden)]
pub fn sha256_hex(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

#[cfg(any(test, feature = "test-utils"))]
thread_local! {
    static TEST_SESSION_BACKEND: std::cell::RefCell<Option<Box<dyn backends::AgentBackend>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn install_test_session_backend(backend: Box<dyn backends::AgentBackend>) {
    TEST_SESSION_BACKEND.with(|slot| *slot.borrow_mut() = Some(backend));
}

#[cfg(any(test, feature = "test-utils"))]
type TestSessionBackendFactory =
    std::sync::Arc<dyn Fn() -> Box<dyn backends::AgentBackend> + Send + Sync>;

#[cfg(any(test, feature = "test-utils"))]
static ORCHESTRATOR_TEST_SESSION_BACKENDS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<usize, TestSessionBackendFactory>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(any(test, feature = "test-utils"))]
fn orchestrator_test_key(orch: &Orchestrator) -> usize {
    std::sync::Arc::as_ptr(&orch.db) as *const () as usize
}

#[cfg(any(test, feature = "test-utils"))]
pub struct OrchestratorTestSessionBackend(usize);

#[cfg(any(test, feature = "test-utils"))]
impl Drop for OrchestratorTestSessionBackend {
    fn drop(&mut self) {
        ORCHESTRATOR_TEST_SESSION_BACKENDS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.0);
    }
}

// WHY: admission promotion and startup recovery start sessions on Tokio's
// blocking pool, which the thread-local injection cannot reach.
#[cfg(any(test, feature = "test-utils"))]
pub fn install_orchestrator_test_session_backend(
    orch: &Orchestrator,
    factory: impl Fn() -> Box<dyn backends::AgentBackend> + Send + Sync + 'static,
) -> OrchestratorTestSessionBackend {
    let key = orchestrator_test_key(orch);
    ORCHESTRATOR_TEST_SESSION_BACKENDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key, std::sync::Arc::new(factory));
    OrchestratorTestSessionBackend(key)
}

fn backend_for_session(
    #[cfg_attr(not(any(test, feature = "test-utils")), allow(unused_variables))]
    orch: &Orchestrator,
    name: Option<&str>,
) -> Box<dyn backends::AgentBackend> {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(backend) = TEST_SESSION_BACKEND.with(|slot| slot.borrow_mut().take()) {
        return backend;
    }
    #[cfg(any(test, feature = "test-utils"))]
    {
        let factory = ORCHESTRATOR_TEST_SESSION_BACKENDS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&orchestrator_test_key(orch))
            .cloned();
        if let Some(factory) = factory {
            return factory();
        }
    }
    backends::backend_for_name(name)
}

#[doc(hidden)]
pub struct RoutedSelection {
    pub(crate) account_id: Option<String>,
    #[doc(hidden)]
    pub identity: cairn_core_base::identity::RuntimeIdentity,
    subscription: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum SelectionMode {
    Probe,
    Serve,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AccountPolicySource {
    Execution,
    Project,
}

impl AccountPolicySource {
    fn scope(self) -> &'static str {
        match self {
            Self::Execution => "this execution",
            Self::Project => "this project",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ExplicitAccount {
    pub(crate) id: String,
    pub(crate) source: AccountPolicySource,
}

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct AccountPolicy {
    pub(crate) explicit: Option<ExplicitAccount>,
    pub(crate) gone: Vec<ExplicitAccount>,
}

impl AccountPolicy {
    #[doc(hidden)]
    pub fn resolve(
        orch: &Orchestrator,
        provider: crate::credentials::RoutedProvider,
        project_id: Option<&str>,
        snapshot_account: Option<&str>,
    ) -> Self {
        let store = orch.provider_metadata().ok().flatten();
        let project_account = store
            .as_ref()
            .and_then(|store| store.routed_project_override(provider, project_id))
            .map(str::to_string);
        let named = snapshot_account
            .map(|id| ExplicitAccount {
                id: id.to_string(),
                source: AccountPolicySource::Execution,
            })
            .into_iter()
            .chain(project_account.map(|id| ExplicitAccount {
                id,
                source: AccountPolicySource::Project,
            }));
        let mut policy = Self::default();
        for candidate in named {
            let exists = store.as_ref().is_none_or(|store| {
                store
                    .accounts
                    .iter()
                    .any(|account| account.id == candidate.id)
            });
            if exists || provider == crate::credentials::RoutedProvider::Agy {
                policy.explicit = Some(candidate);
                break;
            }
            policy.gone.push(candidate);
        }
        policy
    }

    #[doc(hidden)]
    pub fn explicit_id(&self) -> Option<&str> {
        self.explicit.as_ref().map(|explicit| explicit.id.as_str())
    }

    fn names_execution_account(&self) -> bool {
        self.explicit
            .as_ref()
            .is_some_and(|explicit| explicit.source == AccountPolicySource::Execution)
    }

    fn set_aside_notes(&self) -> Vec<String> {
        self.gone
            .iter()
            .map(|gone| {
                format!(
                    "account {} selected for {} no longer exists",
                    gone.id,
                    gone.source.scope()
                )
            })
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub enum RouteRefusal {
    NoSupply(cairn_models::types::supply::CapacityRefusal),
    Refused(String),
}

impl std::fmt::Display for RouteRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSupply(refusal) => f.write_str(&refusal.reason),
            Self::Refused(message) => f.write_str(message),
        }
    }
}

impl From<RouteRefusal> for String {
    fn from(refusal: RouteRefusal) -> Self {
        refusal.to_string()
    }
}

impl From<String> for RouteRefusal {
    fn from(message: String) -> Self {
        Self::Refused(message)
    }
}

fn provider_name(provider: crate::credentials::RoutedProvider) -> &'static str {
    match provider {
        crate::credentials::RoutedProvider::Claude => "Claude",
        crate::credentials::RoutedProvider::Codex => "Codex",
        crate::credentials::RoutedProvider::Agy => "Antigravity",
    }
}

pub(crate) fn provider_has_no_account_in_scope(
    store: Option<&crate::credentials::ProviderMetadata>,
    provider: crate::credentials::RoutedProvider,
    project_id: Option<&str>,
    explicit_account: Option<&str>,
) -> bool {
    let Some(store) = store else {
        return explicit_account.is_none();
    };
    explicit_account.is_none()
        && store
            .routed_account_diagnostics(
                provider,
                project_id,
                None,
                None,
                None,
                chrono::Utc::now().timestamp(),
            )
            .iter()
            .all(|account| account.cause == Some(crate::credentials::RejectionCause::OutOfScope))
}

pub(crate) fn unreadable_accounts(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    requested_model: Option<&str>,
) -> Option<RouteRefusal> {
    let reason = orch.provider_metadata().err()?;
    log::warn!(
        "{} routing waits: provider accounts cannot be read: {reason}",
        provider.backend()
    );
    Some(RouteRefusal::NoSupply(
        cairn_attention::wakes::provider_limits::sign_in_wait(provider.backend(), requested_model),
    ))
}

#[doc(hidden)]
pub fn routing_refusal(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    project_id: Option<&str>,
    explicit_account: Option<&str>,
    requested_model: Option<&str>,
    text: String,
) -> RouteRefusal {
    use crate::credentials::{RejectionCause, RoutedAvailability};
    if let Some(wait) = unreadable_accounts(orch, provider, requested_model) {
        return wait;
    }
    if provider == crate::credentials::RoutedProvider::Agy {
        let now = chrono::Utc::now().timestamp();
        let (retry_at, retry_account) = match orch.routed_availability(
            provider,
            project_id,
            explicit_account,
            requested_model,
            now,
        ) {
            RoutedAvailability::At(at, account) if at > now => (Some(at), Some(account)),
            _ => (None, None),
        };
        return RouteRefusal::NoSupply(cairn_models::types::supply::CapacityRefusal {
            subject: format!("agy/{}", requested_model.unwrap_or("the requested model")),
            reason: text,
            retry_at,
            retry_account,
        });
    }
    let store = orch.provider_metadata().ok().flatten();
    let subject = format!(
        "{}/{}",
        provider.backend(),
        requested_model.unwrap_or("its model")
    );
    if provider_has_no_account_in_scope(store.as_ref(), provider, project_id, explicit_account) {
        let name = provider_name(provider);
        return RouteRefusal::NoSupply(cairn_models::types::supply::CapacityRefusal {
            subject,
            reason: format!(
                "{text}. No {name} account remains for this project; add or sign in to a {name} account in Settings → Providers to continue"
            ),
            retry_at: None,
            retry_account: None,
        });
    }
    let Some(store) = store else {
        return RouteRefusal::Refused(text);
    };
    let now = chrono::Utc::now().timestamp();
    let supply = store
        .routed_account_diagnostics(
            provider,
            project_id,
            explicit_account,
            None,
            requested_model,
            now,
        )
        .iter()
        .filter(|account| {
            !matches!(
                account.cause,
                Some(RejectionCause::OutOfScope | RejectionCause::OtherAccountSelected)
            )
        })
        .any(|account| account.cause.is_none_or(RejectionCause::is_supply));
    if !supply {
        return RouteRefusal::Refused(text);
    }
    // WHY: `Now` disagrees with the refusal just met; trusting it would release
    // the hold into the same refusal at once, so it waits for the re-check.
    let (retry_at, retry_account) = match store.routed_availability(
        provider,
        project_id,
        explicit_account,
        requested_model,
        now,
    ) {
        RoutedAvailability::At(at, account) => (Some(at), Some(account)),
        _ => (None, None),
    };
    RouteRefusal::NoSupply(cairn_models::types::supply::CapacityRefusal {
        subject,
        reason: text,
        retry_at,
        retry_account,
    })
}

fn route(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    project_id: Option<&str>,
    explicit: Option<&ExplicitAccount>,
    requested_model: Option<&str>,
    job_id: Option<&str>,
    mode: SelectionMode,
) -> Result<RoutedSelection, RouteRefusal> {
    let explicit_id = explicit.map(|explicit| explicit.id.as_str());
    let selected = orch.select_routed_identity_among(
        provider,
        project_id,
        explicit_id,
        None,
        requested_model,
        job_id,
        matches!(mode, SelectionMode::Serve),
    );
    match selected {
        Some((account_id, identity)) => Ok(RoutedSelection {
            account_id: Some(account_id),
            identity,
            subscription: true,
        }),
        None => resolve_routed_fallback(orch, provider, project_id, explicit, requested_model),
    }
}

#[doc(hidden)]
pub fn select_routed_serving_identity(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    project_id: Option<&str>,
    requested_model: Option<&str>,
    mode: SelectionMode,
) -> Result<RoutedSelection, String> {
    use crate::credentials::RoutedProvider;
    if provider == RoutedProvider::Agy {
        return Err("Antigravity supports sessions only".into());
    }
    let policy = AccountPolicy::resolve(orch, provider, project_id, None);
    let selection = route(
        orch,
        provider,
        project_id,
        policy.explicit.as_ref(),
        requested_model,
        None,
        mode,
    )?;
    let authenticated = match provider {
        RoutedProvider::Claude => selection.identity.claude_auth.is_some(),
        RoutedProvider::Codex => selection.identity.codex_auth.is_some(),
        RoutedProvider::Agy => false,
    };
    if authenticated {
        Ok(selection)
    } else {
        Err(no_credential_cure(provider).to_string())
    }
}

fn no_credential_cure(provider: crate::credentials::RoutedProvider) -> &'static str {
    match provider {
        crate::credentials::RoutedProvider::Claude => {
            crate::backends::claude::NO_CLAUDE_CREDENTIAL
        }
        crate::credentials::RoutedProvider::Codex => crate::backends::codex::NO_CODEX_CREDENTIAL,
        crate::credentials::RoutedProvider::Agy => {
            "No isolated Antigravity account is available on this host. Add or reconnect one in Settings → Providers."
        }
    }
}

enum SessionRoute {
    Pinned(cairn_core_base::identity::RuntimeIdentity),
    Selected(RoutedSelection),
}

struct SessionRouteRequest<'a> {
    job_id: Option<&'a str>,
    mode: SelectionMode,
}

fn route_session(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    pinned_account: Option<&str>,
    project_id: Option<&str>,
    requested_model: Option<&str>,
    policy: &AccountPolicy,
    request: SessionRouteRequest<'_>,
) -> Result<SessionRoute, RouteRefusal> {
    // WHY: a session keeps its pin while that account can serve, because its
    // conversation and prompt cache live there; policy chooses only for a
    // session with no usable pin, so a warm process and a cold resume agree.
    if let Some(identity) = pinned_account.and_then(|account_id| {
        orch.resolve_available_routed_account(provider, project_id, account_id, requested_model)
    }) {
        return Ok(SessionRoute::Pinned(identity));
    }
    route(
        orch,
        provider,
        project_id,
        policy.explicit.as_ref(),
        requested_model,
        request.job_id,
        request.mode,
    )
    .map(SessionRoute::Selected)
}

#[doc(hidden)]
pub fn routed_session_can_launch(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    pinned_account: Option<&str>,
    project_id: Option<&str>,
    requested_model: Option<&str>,
    snapshot_account_id: Option<&str>,
) -> bool {
    route_session(
        orch,
        provider,
        pinned_account,
        project_id,
        requested_model,
        &AccountPolicy::resolve(orch, provider, project_id, snapshot_account_id),
        SessionRouteRequest {
            job_id: None,
            mode: SelectionMode::Probe,
        },
    )
    .is_ok()
}

pub(crate) fn resolve_agy_fork_identity(
    orch: &Orchestrator,
    session_id: &str,
    source_backend_id: &str,
    project_id: Option<&str>,
    requested_model: Option<&str>,
) -> Result<Option<cairn_core_base::identity::RuntimeIdentity>, RouteRefusal> {
    if let Some(wait) = unreadable_accounts(
        orch,
        crate::credentials::RoutedProvider::Agy,
        requested_model,
    ) {
        return Err(wait);
    }
    let (session, parent) = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let session_id = session_id.to_string();
        move || async move {
            let session = crate::sessions::queries::get(&db, &session_id).await?;
            let parent = match session.parent_session_id.as_deref() {
                Some(parent_id) => Some(crate::sessions::queries::get(&db, parent_id).await?),
                None => None,
            };
            Ok((session, parent))
        }
    })?;
    let parent = parent
        .filter(|row| row.backend.eq_ignore_ascii_case("agy"))
        .filter(|row| row.backend_id.as_deref() == Some(source_backend_id))
        .ok_or_else(|| RouteRefusal::Refused("Antigravity fork source is unavailable".into()))?;
    if session.account_id.is_some() && session.account_id != parent.account_id {
        return Err(RouteRefusal::Refused(
            "Antigravity fork cannot change the source account".into(),
        ));
    }
    let Some(account_id) = parent.account_id else {
        return Ok(orch.resolve_identity_for_project(project_id, None));
    };
    let provider = crate::credentials::RoutedProvider::Agy;
    let identity = orch
        .resolve_available_routed_account(provider, project_id, &account_id, requested_model)
        .ok_or_else(|| {
            RouteRefusal::Refused(
                "The Antigravity profile that owns the fork source is unavailable".into(),
            )
        })?;
    Ok(persist_routed_account_and_resolve_identity(
        orch,
        provider,
        session_id,
        project_id,
        requested_model,
        session.account_id,
        account_id,
        identity,
    )?)
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum AgyResidence {
    Resume,
    Wait,
    Replace(String),
}

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct AgyConversation<'a> {
    pub account: Option<&'a str>,
    pub refused: bool,
    pub lives_here: bool,
}

#[doc(hidden)]
pub fn agy_residence(
    orch: &Orchestrator,
    job_id: &str,
    project_id: Option<&str>,
    model: Option<&str>,
    conversation: AgyConversation<'_>,
    now: i64,
) -> Result<AgyResidence, String> {
    let AgyConversation {
        account: source,
        refused: source_refused,
        lives_here,
    } = conversation;
    let provider = crate::credentials::RoutedProvider::Agy;
    let snapshot = snapshot_account_override_for_job(orch, job_id)?;
    let policy = AccountPolicy::resolve(orch, provider, project_id, snapshot.as_deref());
    // WHY: a conversation with no account lives in the legacy home, so it can
    // resume there whenever no signed-in account takes it over.
    let unmoved = if lives_here && source.is_none() && policy.explicit_id().is_none() {
        AgyResidence::Resume
    } else {
        AgyResidence::Wait
    };
    let Some(mut store) = orch.provider_metadata()? else {
        return Ok(unmoved);
    };
    let lives_here = lives_here
        && !store
            .accounts
            .iter()
            .any(|account| Some(account.id.as_str()) == source && account.signed_in_elsewhere());
    if !store
        .accounts
        .iter()
        .any(|account| account.serves_backend(provider.backend()))
    {
        return Ok(unmoved);
    }
    if !orch.agy_routing_recovered() {
        return Ok(AgyResidence::Wait);
    }
    // WHY: a conversation left on another machine never resumes here, whatever its
    // account's state, so any usable account may carry it on from Cairn's history.
    let source = source.filter(|_| lives_here);
    if let Some(source) = source.filter(|source| !orch.agy_profile_removal_pending(source)) {
        if let Some(account) = store.accounts.iter().find(|account| account.id == source) {
            if orch.acquire_agy_profile(source).is_err() || account.hold().is_some() {
                return Ok(AgyResidence::Wait);
            }
            if !source_refused && !account.quota_blocks_model(model, now) {
                return Ok(
                    if store.routed_account_is_available(provider, project_id, source, model, now) {
                        AgyResidence::Resume
                    } else {
                        AgyResidence::Wait
                    },
                );
            }
        }
    }
    store.accounts.retain(|account| {
        account.serves_backend(provider.backend())
            && cairn_common::paths::resolve_agy_profile_home(&account.id).is_ok()
            && orch.acquire_agy_profile(&account.id).is_ok()
    });
    Ok(orch
        .costed_routed_account(
            &store,
            provider,
            project_id,
            policy.explicit_id(),
            source,
            model,
            Some(job_id),
            now,
        )
        .map_or(unmoved, AgyResidence::Replace))
}

#[doc(hidden)]
pub fn resolve_routed_session_identity(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    session_id: &str,
    project_id: Option<&str>,
    requested_model: Option<&str>,
    snapshot_account_id: Option<&str>,
) -> Result<Option<cairn_core_base::identity::RuntimeIdentity>, RouteRefusal> {
    if let Some(wait) = unreadable_accounts(orch, provider, requested_model) {
        return Err(wait);
    }
    let session = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let session_id = session_id.to_string();
        move || async move { crate::sessions::queries::get(&db, &session_id).await }
    })?;
    if provider == crate::credentials::RoutedProvider::Agy {
        if let Some(account_id) = session.account_id.as_deref() {
            return orch
                .resolve_available_routed_account(provider, project_id, account_id, requested_model)
                .map(Some)
                .ok_or_else(|| {
                    routing_refusal(
                        orch,
                        provider,
                        project_id,
                        Some(account_id),
                        requested_model,
                        "The Antigravity profile that owns this session is unavailable.".into(),
                    )
                });
        }
        if session
            .backend_id
            .as_deref()
            .is_some_and(|id| !id.is_empty())
        {
            return Ok(orch.resolve_identity_for_project(project_id, None));
        }
    }
    let policy = AccountPolicy::resolve(orch, provider, project_id, snapshot_account_id);
    let mut set_aside = policy.set_aside_notes();
    let policy_names_account = if provider == crate::credentials::RoutedProvider::Agy {
        policy.explicit_id().is_some()
    } else {
        policy.names_execution_account()
    };
    if session.account_id.is_none() && !policy_names_account {
        if let Some(account) = selected_account(orch, &session, provider)? {
            match orch.resolve_available_routed_account(
                provider,
                project_id,
                &account.id,
                requested_model,
            ) {
                Some(identity) => {
                    let resolved = persist_routed_account_and_resolve_identity(
                        orch,
                        provider,
                        session_id,
                        project_id,
                        requested_model,
                        None,
                        account.id.clone(),
                        identity,
                    )?;
                    record_routing_fallbacks(
                        orch,
                        session.job_id.as_deref(),
                        &set_aside,
                        Some(&account.id),
                    );
                    return Ok(resolved);
                }
                None => set_aside.push(format!(
                    "account {} was unavailable at launch",
                    account.label
                )),
            }
        }
    }
    let route = route_session(
        orch,
        provider,
        session.account_id.as_deref(),
        project_id,
        requested_model,
        &policy,
        SessionRouteRequest {
            job_id: session.job_id.as_deref(),
            mode: SelectionMode::Serve,
        },
    )?;
    let selection = match route {
        SessionRoute::Pinned(identity) => return Ok(Some(identity)),
        SessionRoute::Selected(selection) => selection,
    };
    record_routing_fallbacks(
        orch,
        session.job_id.as_deref(),
        &set_aside,
        selection.account_id.as_deref(),
    );
    let Some(account_id) = selection
        .account_id
        .clone()
        .filter(|_| selection.subscription)
    else {
        return Ok(Some(selection.identity));
    };
    Ok(persist_routed_account_and_resolve_identity(
        orch,
        provider,
        session_id,
        project_id,
        requested_model,
        session.account_id,
        account_id,
        selection.identity,
    )?)
}

fn selected_account(
    orch: &Orchestrator,
    session: &crate::models::Session,
    provider: crate::credentials::RoutedProvider,
) -> Result<Option<cairn_models::supply::SupplyAccount>, String> {
    let Some(job_id) = session.job_id.as_deref() else {
        return Ok(None);
    };
    let Some(record) = orch.job_selection(job_id)? else {
        return Ok(None);
    };
    if crate::credentials::RoutedProvider::for_backend(&record.chosen.backend) != Some(provider) {
        return Ok(None);
    }
    Ok(record.account)
}

fn record_routing_fallbacks(
    orch: &Orchestrator,
    job_id: Option<&str>,
    set_aside: &[String],
    routed: Option<&str>,
) {
    if set_aside.is_empty() {
        return;
    }
    let outcome = match routed {
        Some(routed) => format!("so the session routed to {routed}"),
        None => "so the session routed as usual".to_string(),
    };
    let clauses: Vec<String> = set_aside
        .iter()
        .map(|note| format!("; {note}, {outcome}"))
        .collect();
    let job = job_id.unwrap_or("(no job)");
    for clause in &clauses {
        log::info!("[select] job {job}{clause}");
    }
    let Some(job_id) = job_id else {
        return;
    };
    let mut record = match orch.job_selection(job_id) {
        Ok(Some(record)) => record,
        Ok(None) => return,
        Err(error) => {
            log::warn!(
                "could not read job {job_id}'s selection to record an account fallback: {error}"
            );
            return;
        }
    };
    let mut changed = false;
    for clause in clauses {
        if !record.provenance.contains(&clause) {
            record.provenance.push_str(&clause);
            changed = true;
        }
    }
    if changed {
        if let Err(error) = orch.store_job_selection(job_id, &record) {
            log::warn!("could not record the account fallback on job {job_id}: {error}");
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn persist_routed_account_and_resolve_identity(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    session_id: &str,
    project_id: Option<&str>,
    requested_model: Option<&str>,
    observed_account_id: Option<String>,
    account_id: String,
    identity: cairn_core_base::identity::RuntimeIdentity,
) -> Result<Option<cairn_core_base::identity::RuntimeIdentity>, String> {
    if observed_account_id.as_deref() != Some(account_id.as_str()) {
        cairn_core_base::storage::run_db_blocking({
            let db = orch.db.local.clone();
            let session_id = session_id.to_string();
            let account_id = account_id.clone();
            let observed_account_id = observed_account_id.clone();
            move || async move {
                if let Some(observed) = observed_account_id {
                    crate::sessions::queries::compare_and_set_account_id(
                        &db,
                        &session_id,
                        &observed,
                        &account_id,
                    )
                    .await
                    .map(|_| ())
                } else {
                    crate::sessions::queries::set_account_id_if_unset(&db, &session_id, &account_id)
                        .await
                        .map(|_| ())
                }
            }
        })?;
    }
    let pinned = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let session_id = session_id.to_string();
        move || async move { crate::sessions::queries::get(&db, &session_id).await }
    })?;
    if pinned.account_id.as_deref() == Some(account_id.as_str()) {
        Ok(Some(identity))
    } else if provider == crate::credentials::RoutedProvider::Agy {
        Err("Antigravity account pin changed before launch".into())
    } else if let Some(winner) = pinned.account_id.as_deref() {
        orch.resolve_available_routed_account(provider, project_id, winner, requested_model)
            .map(Some)
            .ok_or_else(|| {
                format!("The concurrently selected provider account {winner} is unavailable")
            })
    } else {
        Err("Provider account selection did not persist before launch".to_string())
    }
}

#[doc(hidden)]
pub const ACCOUNT_SELECTION_LOG_TARGET: &str = "cairn::account_selection";
#[doc(hidden)]
pub const ACCOUNT_SELECTION_LOG_PREFIX: &str = "Provider account selected: ";

fn account_selection_diagnostic(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    run_id: &str,
    session_id: &str,
    project_id: Option<&str>,
    account_id: &str,
    requested_model: Option<&str>,
) -> Result<serde_json::Value, String> {
    let snapshot_override = snapshot_account_override(orch, run_id)?;
    let policy = AccountPolicy::resolve(orch, provider, project_id, snapshot_override.as_deref());
    let effective_override = policy.explicit_id();
    let candidates = orch
        .provider_metadata()?
        .map(|store| {
            store.routed_account_diagnostics(
                provider,
                project_id,
                effective_override,
                None,
                requested_model,
                chrono::Utc::now().timestamp(),
            )
        })
        .unwrap_or_default();
    Ok(serde_json::json!({
        "runId": run_id,
        "sessionId": session_id,
        "provider": provider.backend(),
        "policy": effective_override.map_or("automatic", |_| "account"),
        "selectedAccountId": account_id,
        "model": requested_model,
        "headroomFamily": requested_model,
        "candidates": candidates,
    }))
}

pub(crate) fn snapshot_account_override(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<Option<String>, String> {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id).await?;
        let row = db
            .query_opt(
                "SELECT e.snapshot, j.agent_config_id FROM runs r JOIN jobs j ON j.id = r.job_id LEFT JOIN executions e ON e.id = j.execution_id WHERE r.id = ?1",
                (run_id,),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .map_err(|e| e.to_string())?;
        snapshot_policy_account(row)
    })
}

#[doc(hidden)]
pub fn snapshot_account_override_for_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        let row = db
            .query_opt(
                "SELECT e.snapshot, j.agent_config_id FROM jobs j LEFT JOIN executions e ON e.id = j.execution_id WHERE j.id = ?1",
                (job_id,),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .map_err(|e| e.to_string())?;
        snapshot_policy_account(row)
    })
}

fn snapshot_policy_account(
    row: Option<(Option<String>, Option<String>)>,
) -> Result<Option<String>, String> {
    let Some((Some(snapshot), Some(agent_id))) = row else {
        return Ok(None);
    };
    let value: serde_json::Value = serde_json::from_str(&snapshot).map_err(|e| e.to_string())?;
    Ok(value
        .get("agents")
        .and_then(|agents| agents.get(&agent_id))
        .and_then(|agent| agent.get("providerAccount"))
        .and_then(|policy| policy.get("account"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_string))
}

#[doc(hidden)]
pub fn resolve_routed_fallback(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    project_id: Option<&str>,
    explicit: Option<&ExplicitAccount>,
    requested_model: Option<&str>,
) -> Result<RoutedSelection, RouteRefusal> {
    if let Some(wait) = unreadable_accounts(orch, provider, requested_model) {
        return Err(wait);
    }
    let provider_name = provider_name(provider);
    let model_name = requested_model.unwrap_or("the requested model");
    let explicit_id = explicit.map(|explicit| explicit.id.as_str());
    let reason = orch
        .routed_account_unavailable_reason(provider, project_id, explicit_id, requested_model)
        .map(|reason| format!(" Reason: {reason}."))
        .unwrap_or_default();

    if let Some(explicit) = explicit {
        return Err(routing_refusal(
            orch,
            provider,
            project_id,
            explicit_id,
            requested_model,
            format!(
                "The {provider_name} account selected for {} is unavailable for {model_name}.{reason}",
                explicit.source.scope()
            ),
        ));
    }

    let store = orch.provider_metadata().map_err(RouteRefusal::Refused)?;
    if let Some((account_id, identity)) = store.as_ref().and_then(|store| {
        let account = store.eligible_routed_api_key_fallback(
            provider,
            project_id,
            None,
            requested_model,
            chrono::Utc::now().timestamp(),
        )?;
        let identity = store.resolve_with_routed_account(provider, project_id, &account.id);
        Some((account.id.clone(), identity))
    }) {
        return Ok(RoutedSelection {
            account_id: Some(account_id),
            identity,
            subscription: false,
        });
    }

    if store
        .as_ref()
        .is_some_and(|store| store.has_routed_accounts(provider, project_id))
    {
        return Err(routing_refusal(
            orch,
            provider,
            project_id,
            None,
            requested_model,
            format!(
                "{provider_name} accounts are configured, but none is currently available for {model_name}.{reason} Try again after resolving the reported account condition."
            ),
        ));
    }

    let cure = no_credential_cure(provider);
    if provider == crate::credentials::RoutedProvider::Agy
        || provider_has_no_account_in_scope(store.as_ref(), provider, project_id, None)
    {
        return Err(RouteRefusal::NoSupply(
            cairn_models::types::supply::CapacityRefusal {
                subject: format!("{}/{model_name}", provider.backend()),
                reason: cure.into(),
                retry_at: None,
                retry_account: None,
            },
        ));
    }
    Err(RouteRefusal::Refused(cure.into()))
}

#[doc(hidden)]
pub fn persist_system_prompt_event(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    backend: &str,
    segments: &[PromptSegment],
) {
    // WHY: the recorded byte spans let teardown archival content-address the
    // static segments and inline only the dynamic tail without re-running assembly.
    let mut full_prompt = String::new();
    let mut segment_map: Vec<serde_json::Value> = Vec::with_capacity(segments.len());
    for seg in segments {
        let byte_offset = full_prompt.len();
        full_prompt.push_str(&seg.text);
        segment_map.push(serde_json::json!({
            "kind": seg.kind,
            "byteOffset": byte_offset,
            "byteLen": seg.text.len(),
        }));
    }

    let hash = sha256_hex(&full_prompt);
    let now = chrono::Utc::now().timestamp() as i32;
    let event_id = ids::mint_child(run_id);
    let run_id_owned = run_id.to_string();
    let session_id_owned = session_id.map(|s| s.to_string());
    let full_prompt_owned = full_prompt.clone();

    let transcript_event = TranscriptEvent {
        event_type: "system:prompt".to_string(),
        session_id: session_id_owned.clone(),
        parent_tool_use_id: None,
        content: Some(full_prompt_owned.clone()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(serde_json::json!({
            "backend": backend,
            "bytes": full_prompt.len(),
            "hash": hash,
            "segments": segment_map,
        })),
    };
    let data = transcript_event.observed().to_event_json();
    let insert_result = run_db_blocking({
        let dbs = orch.db.clone();
        let event_id = event_id.clone();
        let run_id = run_id_owned.clone();
        let session_id = session_id_owned.clone();
        let data = data.clone();
        let hash = hash.clone();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            db.write(|conn| {
                let event_id = event_id.clone();
                let run_id = run_id.clone();
                let session_id = session_id.clone();
                let data = data.clone();
                let hash = hash.clone();
                Box::pin(async move {
                    // WHY: a live-only reader suffices: setup reads the running
                    // session's own events before teardown archives anything,
                    // so it never meets an archived stub.
                    let latest_data = if let Some(ref session_id) = session_id {
                        let mut rows = conn
                            .query(
                                "SELECT data
                                 FROM events
                                 WHERE event_type = 'system:prompt'
                                   AND session_id = ?1
                                 ORDER BY sequence DESC
                                 LIMIT 1",
                                (session_id.as_str(),),
                            )
                            .await?;
                        cairn_core_base::storage::next_text(&mut rows, 0).await?
                    } else {
                        let mut rows = conn
                            .query(
                                "SELECT data
                                 FROM events
                                 WHERE event_type = 'system:prompt'
                                   AND run_id = ?1
                                   AND session_id IS NULL
                                 ORDER BY sequence DESC
                                 LIMIT 1",
                                (run_id.as_str(),),
                            )
                            .await?;
                        cairn_core_base::storage::next_text(&mut rows, 0).await?
                    };

                    if latest_data
                        .as_deref()
                        .and_then(|data| serde_json::from_str::<TranscriptEvent>(data).ok())
                        .and_then(|event| event.raw)
                        .and_then(|raw| {
                            raw.get("hash")
                                .and_then(|value| value.as_str())
                                .map(str::to_string)
                        })
                        .as_deref()
                        == Some(hash.as_str())
                    {
                        return Ok(false);
                    }

                    crate::transcripts::stream_store::insert_event_conn(
                        conn,
                        &crate::transcripts::stream_store::EventInsert {
                            selected_model: None,
                            id: event_id.clone(),
                            run_id: run_id.clone(),
                            session_id: session_id.clone(),
                            timestamp: now,
                            event_type: "system:prompt".to_string(),
                            data: data.clone(),
                            parent_tool_use_id: None,
                            created_at: now,
                            input_tokens: None,
                            cache_read_tokens: None,
                            cache_create_tokens: None,
                            output_tokens: None,
                            thinking_tokens: None,
                            turn_id: None,
                            cost_usd: None,
                        },
                    )
                    .await?;
                    Ok(true)
                })
            })
            .await
            .map_err(|e| e.to_string())
        }
    });

    match insert_result {
        Ok(true) => {
            let _ = orch.services.emitter.emit(
                "db-change",
                crate::notify::event_db_change_for_run(
                    orch.db.local.clone(),
                    run_id,
                    session_id,
                    "insert",
                ),
            );
        }
        Ok(false) => {}
        Err(error) => log::error!(
            "Failed to persist system prompt event for run {}: {}",
            &run_id[..run_id.len().min(8)],
            error
        ),
    }
}

#[doc(hidden)]
pub struct SessionDbContext {
    home_uri: String,
    run_issue_id: Option<String>,
    project_id: Option<String>,
    project_key: Option<String>,
    project_path: Option<std::path::PathBuf>,
    #[doc(hidden)]
    pub effective_base_branch: Option<String>,
    managed_branch: Option<String>,
    job_id: Option<String>,
    recipe_node_id: Option<String>,
    #[doc(hidden)]
    pub goal_objective: Option<String>,
    #[doc(hidden)]
    pub clear_native_goal: bool,
    #[doc(hidden)]
    pub available_threads: Vec<(cairn_uri::ThreadHome, Option<String>)>,
    project_roots: Vec<(i64, String)>,
}

impl SessionDbContext {
    #[doc(hidden)]
    pub fn is_root_thread_session(&self) -> bool {
        self.clear_native_goal
            && cairn_uri::parse_uri(&self.home_uri)
                .as_ref()
                .and_then(cairn_uri::thread_root)
                .is_some_and(|(_, home)| home.is_root())
    }
}

const PROJECT_ROOTS_SHOWN: usize = 30;

#[doc(hidden)]
pub const PROJECT_ROOTS_SQL: &str = "SELECT number, statement FROM tenets
      WHERE project_id = ?1 AND is_root = 1 AND status = 'approved'
      ORDER BY number LIMIT ?2";

#[doc(hidden)]
pub fn build_project_roots_section(project_key: &str, roots: &[(i64, String)]) -> Option<String> {
    if roots.is_empty() {
        return None;
    }
    let tenets = cairn_uri::build_project_tenets_uri(project_key);
    let mut out = format!(
        "## Project Roots\n\nThe approved Root tenets: the top of this project's tenet tree. Each one's place, children and rationale: {tenets}/<n>.\n\n"
    );
    for (number, statement) in roots.iter().take(PROJECT_ROOTS_SHOWN) {
        out.push_str(&format!("- #{number} {statement}\n"));
    }
    if roots.len() > PROJECT_ROOTS_SHOWN {
        out.push_str(&format!("\nEvery Root: {tenets}?parent=root\n"));
    }
    Some(out)
}

#[doc(hidden)]
pub fn session_db_context(orch: &Orchestrator, run_id: &str) -> Result<SessionDbContext, String> {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT runs.issue_id,
                                COALESCE(runs.project_id, issues.project_id) AS project_id,
                                projects.key,
                                projects.repo_path,
                                COALESCE(jobs.base_branch, projects.default_branch) AS effective_base_branch,
                                runs.job_id,
                                jobs.recipe_node_id,
                                CASE
                                    WHEN jobs.thread_id IS NOT NULL
                                         AND jobs.parent_job_id IS NULL
                                         AND jobs.uri_segment = 'thread'
                                    THEN NULL
                                    ELSE COALESCE(
                                        jobs.task_description,
                                        CASE
                                            WHEN issues.description IS NULL OR issues.description = '' THEN issues.title
                                            ELSE issues.title || '\n\n' || issues.description
                                        END
                                    )
                                END AS goal_objective,
                                CASE
                                    WHEN jobs.thread_id IS NOT NULL
                                         AND jobs.parent_job_id IS NULL
                                         AND jobs.uri_segment = 'thread'
                                    THEN 1 ELSE 0
                                END AS clear_native_goal,
                                jobs.parent_job_id, jobs.branch
                         FROM runs
                         LEFT JOIN issues ON runs.issue_id = issues.id
                         LEFT JOIN projects ON COALESCE(runs.project_id, issues.project_id) = projects.id
                         LEFT JOIN jobs ON runs.job_id = jobs.id
                         WHERE runs.id = ?1",
                        (run_id.as_str(),),
                    )
                    .await?;

                let Some(row) = rows.next().await? else {
                    return Err(DbError::internal(format!("Failed to get run: {}", run_id)));
                };

                let run_issue_id = row.opt_text(0)?;
                let project_id = row.opt_text(1)?;
                let project_key = row.opt_text(2)?;
                let project_path = row.opt_text(3)?.map(std::path::PathBuf::from);
                let effective_base_branch = row.opt_text(4)?;
                let job_id = row.opt_text(5)?;
                let recipe_node_id = row.opt_text(6)?;
                let base_goal_objective = row.opt_text(7)?;
                let delegated_task = row.opt_text(9)?.is_some();
                let goal_objective = match (base_goal_objective, job_id.as_deref()) {
                    (Some(base), Some(job_id)) => {
                        let todos = crate::todos::get_todos_for_job_conn(conn, job_id).await?;
                        Some(crate::todos::render_goal_objective(&base, &todos))
                    }
                    (base, _) => base,
                };
                let clear_native_goal = match job_id.as_deref() {
                    Some(job_id) => {
                        crate::todos::is_standing_thread_job_conn(conn, job_id).await?
                    }
                    None => false,
                };
                let home_uri = match job_id.as_deref() {
                    Some(job_id) => cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, job_id)
                        .await?
                        .ok_or_else(|| DbError::internal(format!("Cannot build home URI for run {run_id}")))?,
                    None => return Err(DbError::internal(format!("Run {run_id} has no job"))),
                };

                let mut available_threads = Vec::new();
                if let Some(project_id) = project_id.as_deref().filter(|_| !delegated_task) {
                    let mut thread_rows = conn
                        .query(
                            "SELECT t.name, t.jurisdiction, parent.name FROM threads t
                               LEFT JOIN threads parent ON parent.id = t.parent_thread_id
                              WHERE t.project_id = ?1 AND t.status = 'active'
                                AND (parent.id IS NULL OR parent.status = 'active')
                              ORDER BY COALESCE(parent.name, t.name), parent.name IS NOT NULL, t.name",
                            (project_id,),
                        )
                        .await?;
                    while let Some(thread_row) = thread_rows.next().await? {
                        available_threads.push((
                            cairn_db::lineage::thread_home(
                                thread_row.text(0)?,
                                thread_row.opt_text(2)?,
                            ),
                            thread_row.opt_text(1)?,
                        ));
                    }
                }

                let mut project_roots = Vec::new();
                if let Some(project_id) = project_id.as_deref() {
                    let mut root_rows = conn
                        .query(
                            PROJECT_ROOTS_SQL,
                            (project_id, (PROJECT_ROOTS_SHOWN + 1) as i64),
                        )
                        .await?;
                    while let Some(root_row) = root_rows.next().await? {
                        project_roots.push((root_row.i64(0)?, root_row.text(1)?));
                    }
                }

                Ok(SessionDbContext {
                    project_roots,
                    home_uri,
                    run_issue_id,
                    project_id,
                    project_key,
                    project_path,
                    effective_base_branch,
                    managed_branch: row.opt_text(10)?,
                    job_id,
                    recipe_node_id,
                    goal_objective,
                    clear_native_goal,
                    available_threads,
                })
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

fn resolve_ctx_self_targets(
    orch: &Orchestrator,
    execution_id: &str,
    node_id: &str,
) -> Vec<crate::models::OutputSchemaInfo> {
    let dbs = orch.db.clone();
    let execution_id = execution_id.to_string();
    let node_id = node_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_execution(&dbs, &execution_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            let execution_id = execution_id.clone();
            let node_id = node_id.clone();
            Box::pin(async move {
                crate::execution::jobs::resolve_ctx_self_schemas_conn(conn, &node_id, &execution_id)
                    .await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or_default()
}

async fn managed_launch_base(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    job_id: &str,
    branch: &str,
) -> Option<String> {
    if branch.trim().is_empty() {
        return None;
    }
    let relationship = super::base_advance::preparation::load_relationship(
        db,
        &orch.config_dir,
        project,
        branch,
        Some(job_id),
        None,
    )
    .await
    .ok()?;
    (relationship.base_branch == relationship.project_default && relationship.base_branch != branch)
        .then_some(relationship.base_branch)
}

#[doc(hidden)]
pub async fn capture_launch_branch(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    repo_path: &Path,
    job_id: &str,
    branch: &str,
    prepared_head: Option<&str>,
) -> Option<cairn_core_base::storage::PreparedLaunchBranch> {
    let base_ref = managed_launch_base(orch, db, project, job_id, branch).await?;

    // WHY: a project checkout can hold a branch of this name, but it is not the
    // launch's authority, so a missing store must not fall back to it.
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    if !cairn_core_base::jj::is_jj_dir(&store) {
        return None;
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let head = match prepared_head {
        Some(head) => head.to_string(),
        None => cairn_core_base::jj::bookmark_commit_checked(&jj, &store, branch).ok()??,
    };
    let tip = cairn_core_base::jj::base_commit_checked(&jj, &store, &base_ref).ok()??;
    let fork = cairn_vcs::merge_base(&store, &head, &tip).await.ok()?;
    Some(cairn_core_base::storage::PreparedLaunchBranch {
        branch: branch.to_string(),
        base_ref,
        base: fork.base,
        head: fork.left,
    })
}

fn resolve_compile_advisory_line(
    orch: &Orchestrator,
    run_id: &str,
    context: &SessionDbContext,
    prepared: Option<&cairn_core_base::storage::PreparedLaunchBranch>,
) -> Option<String> {
    let project = context.project_id.as_deref()?;
    let repo_path = context.project_path.as_deref()?;
    let job_id = context.job_id.as_deref()?;
    let branch = context.managed_branch.as_deref()?;
    run_db_blocking(|| async {
        let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
            .await
            .map_err(|e| e.to_string())?;
        let snapshot = if let Some(prepared) = prepared {
            if prepared.branch != branch
                || managed_launch_base(orch, &db, project, job_id, branch)
                    .await
                    .as_deref()
                    != Some(prepared.base_ref.as_str())
            {
                return Ok::<_, String>(None);
            }
            prepared.clone()
        } else {
            let Some(snapshot) =
                capture_launch_branch(orch, &db, project, repo_path, job_id, branch, None).await
            else {
                return Ok(None);
            };
            snapshot
        };

        Ok(crate::execution::checks_base_compile::launch_advisory(
            orch,
            &db,
            project,
            &snapshot.base_ref,
            &snapshot.base,
            &snapshot.head,
        )
        .await
        .map(|advisory| advisory.launch_line()))
    })
    .ok()
    .flatten()
}

fn resolve_placement_default_line(
    orch: &Orchestrator,
    run_id: &str,
    job_id: &str,
) -> Option<String> {
    let dbs = orch.db.clone();
    let (run_id, job_id) = (run_id.to_string(), job_id.to_string());
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|e| e.to_string())?;
        Ok::<_, String>(
            cairn_fleet::placement_default::for_job(&db, &job_id)
                .await
                .and_then(|default| default.orientation_line()),
        )
    })
    .ok()
    .flatten()
}

#[doc(hidden)]
pub fn resolve_merge_authority_line(orch: &Orchestrator, project_id: &str) -> Option<String> {
    use cairn_core_base::merge_requests::landing_policy::load_base_merge_authority;
    let line = run_db_blocking(|| async {
        let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
            .await
            .map_err(|error| error.to_string())?;
        if load_base_merge_authority(&db, project_id).await?
            == crate::models::BaseMergeAuthority::Agents
        {
            return Ok::<_, String>(None);
        }
        let base = super::landing::checkout::resolve_project_default_branch(orch, project_id, "")
            .await
            .map_or_else(
                |_| "the base branch".to_string(),
                |base| format!("`{base}`"),
            );
        Ok(Some(format!(
            "Merges into {base}: the operator only. Bring a green pull request to the operator; `merge` and `merge_when_ready` are refused"
        )))
    });
    line.unwrap_or_else(|error| {
        log::warn!("orientation omits who may merge into project {project_id}'s base: {error}");
        None
    })
}

fn resolve_attached_buckets_section(orch: &Orchestrator, run_id: &str) -> Option<String> {
    let dbs = orch.db.clone();
    let grants = orch.db.local.clone();
    let run_id = run_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|e| e.to_string())?;
        let facts = db
            .read(|conn| {
                let run_id = run_id.clone();
                Box::pin(async move {
                    crate::authorization::holder::holder_facts_conn(conn, &run_id).await
                })
            })
            .await
            .map_err(|e| e.to_string())?;
        let Some((project_id, issue_id)) = facts.and_then(|facts| {
            facts
                .issue
                .map(|issue| (facts.project_id.clone(), issue.issue_id))
        }) else {
            return Ok(None);
        };
        let attached =
            crate::authorization::buckets::attached_buckets(&db, &grants, &project_id, &issue_id)
                .await?;
        Ok::<_, String>(crate::authorization::buckets::render_attached_buckets(
            &attached,
        ))
    })
    .ok()
    .flatten()
}

fn resolve_linear_sessions_section(orch: &Orchestrator, run_id: &str) -> Option<String> {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|error| error.to_string())?;
        let issue_id = db
            .query_text(
                "SELECT j.issue_id FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = ?1 AND j.parent_job_id IS NULL AND j.issue_id IS NOT NULL",
                (run_id,),
            )
            .await
            .map_err(|error| error.to_string())?;
        let Some(issue_id) = issue_id else {
            return Ok(None);
        };
        let sessions = crate::linear::attached_sessions(&dbs.local, &issue_id).await?;
        Ok::<_, String>(crate::linear::render_attached_sessions(&sessions))
    })
    .ok()
    .flatten()
}

fn resolve_is_long_running(
    orch: &Orchestrator,
    execution_id: &str,
    node_id: &str,
    requires_output: bool,
) -> bool {
    let dbs = orch.db.clone();
    let execution_id = execution_id.to_string();
    let node_id = node_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_execution(&dbs, &execution_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            let execution_id = execution_id.clone();
            let node_id = node_id.clone();
            Box::pin(async move {
                crate::execution::jobs::is_long_running_node_conn(
                    conn,
                    &node_id,
                    &execution_id,
                    requires_output,
                )
                .await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or(false)
}

fn resolve_is_delivery(orch: &Orchestrator, execution_id: &str, node_id: &str) -> bool {
    let dbs = orch.db.clone();
    let execution_id = execution_id.to_string();
    let node_id = node_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_execution(&dbs, &execution_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            let execution_id = execution_id.clone();
            let node_id = node_id.clone();
            Box::pin(async move {
                crate::execution::jobs::is_delivery_node_conn(conn, &node_id, &execution_id).await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or(false)
}

#[doc(hidden)]
pub fn build_output_artifact_section(
    info: &crate::models::OutputSchemaInfo,
    schema_value: &serde_json::Value,
    delivery: bool,
) -> String {
    let name = info.artifact_name.as_deref().unwrap_or("artifact");
    let when = if delivery {
        "When your committed head is ready for review, publish it"
    } else {
        "When your work is complete, record your result as this node's output artifact"
    };
    let mut section = format!(
        "## Output artifact\n\n{when}: write it with the `write` verb to `cairn:~/{name}` (mode `create`; use mode `patch` to revise). The payload is validated against the schema below before it is accepted.\n\n"
    );
    if let Some(description) = info.description.as_deref() {
        let description = description.trim();
        if !description.is_empty() {
            section.push_str(description);
            section.push_str("\n\n");
        }
    }
    section.push_str(&render_schema_fields(schema_value));
    if delivery {
        section.push_str(
            "\nWriting this artifact opens your pull request; it does not end your turn or your session. Each write submits your committed head for review once Cairn has published it, and the write's reply says which head was submitted. A later write updates the same PR in place, so write it again only for a new committed head or new PR prose; commits you have not submitted start no review and no handoff checks. Once a head is submitted its review starts, and review findings, check results and the filer's messages wake this same session. Ending a turn to wait for that feedback is normal; your work ends when the issue resolves.",
        );
        return section;
    }
    section.push_str(
        "\nWriting this artifact is the last action of your turn. The write itself signals that your work is ready — it notifies the user and pauses the run for review; a reply to this same session continues it.",
    );
    if matches!(info.confirm_policy, crate::models::ConfirmPolicy::User) {
        section.push_str(
            " The artifact is held for user confirmation before downstream work proceeds.",
        );
    }
    section
}

#[doc(hidden)]
pub fn render_skill_catalog(
    groups: &cairn_config::skills::SkillGroups,
    pinned_ids: &std::collections::HashSet<&str>,
) -> String {
    let unlisted: Vec<_> = groups
        .on_demand()
        .filter(|skill| !pinned_ids.contains(skill.id.as_str()))
        .collect();
    let mut rows: Vec<_> = groups
        .top_level()
        .chain(
            unlisted
                .iter()
                .flat_map(|parent| groups.children(&parent.id)),
        )
        .collect();
    rows.sort_by(|a, b| a.name.cmp(&b.name));
    let mut body = String::new();
    for skill in rows {
        let mut children = groups
            .children(&skill.id)
            .filter(|child| {
                !pinned_ids.contains(child.id.as_str()) && !groups.is_on_demand(&child.id)
            })
            .peekable();
        if pinned_ids.contains(skill.id.as_str()) {
            if children.peek().is_none() {
                continue;
            }
            body.push_str(&format!("- **{}**\n", skill.name));
        } else if groups.is_on_demand(&skill.id) {
            continue;
        } else {
            body.push_str(&format!(
                "- **{}** (`{}`): {}\n",
                skill.name, skill.id, skill.description
            ));
        }
        for child in children {
            body.push_str(&format!("  - `{}`\n", child.id));
        }
    }
    const FIND: &str = "Find one by what it covers with `search({items:[{query:\"...\", kind:\"skill\"}]})`, or browse them all at `cairn://skills`.";
    const READ: &str = "Read `cairn://skills/<id>` for any listed skill. Read a parent for descriptions of its indented skills, or `cairn://skills` for the full inventory";
    let more = match unlisted.len() {
        1 => "1 more specialized skill is available but not listed here.".to_string(),
        count => format!("{count} more specialized skills are available but not listed here."),
    };
    match (body.is_empty(), unlisted.is_empty()) {
        (true, true) => body,
        (true, false) => format!("## Skills\n\n{more} {FIND}\n"),
        (false, true) => format!("## Skills\n\n{READ}:\n\n{body}"),
        (false, false) => format!("## Skills\n\n{READ}. {more} {FIND}\n\n{body}"),
    }
}

#[doc(hidden)]
pub fn declarative_owner_base<'a>(body: &'a str, neutral_owner_body: Option<&str>) -> &'a str {
    if neutral_owner_body == Some(body) {
        "You own this execution. Carry the work through its contract while preserving the integrity of the project."
    } else {
        body
    }
}

#[doc(hidden)]
pub fn declarative_owner_sections(
    snapshot: &crate::models::ExecutionSnapshot,
    owner: &str,
    settings: &cairn_domain::EffectiveExecutionSettings,
) -> String {
    use crate::models::{ConfirmPolicy, RecipeNodeType};

    let mut sections = settings
        .addons_pinned
        .iter()
        .map(|addon| addon.body.trim())
        .filter(|body| !body.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let legacy_flags = settings.addons.is_empty() && settings.addons_pinned.is_empty();
    let legacy_plan = legacy_flags && settings.has_addon("plan");
    let mut delivery = Vec::new();
    for edge in snapshot
        .recipe
        .edges
        .iter()
        .filter(|edge| edge.source_node_id == owner)
    {
        let Some(target) = snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| node.id == edge.target_node_id)
        else {
            continue;
        };
        match (edge.source_handle.as_str(), &target.node_type) {
            ("context-self", RecipeNodeType::Artifact) => {
                if let Some(artifact) = &target.artifact_config {
                    let mut wire = if legacy_plan {
                        format!(
                            "## Plan\n\nWrite your implementation plan to `cairn:~/{}` (mode `create`).",
                            artifact.name
                        )
                    } else {
                        format!(
                            "Artifact: `cairn:~/{}` (mode `create`; use `patch` to revise).",
                            artifact.name
                        )
                    };
                    if artifact.confirm_policy == ConfirmPolicy::User {
                        if legacy_plan {
                            wire.push_str(" Write it on its own: the call waits for confirmation. If changes are requested, revise the plan with mode `patch` and wait again. Resume implementation in this same session after approval.");
                        } else {
                            wire.push_str(" The write waits for user confirmation.");
                        }
                    }
                    if let Some(schema) = &artifact.schema {
                        wire.push_str("\n\n");
                        wire.push_str(&render_schema_fields(schema));
                    }
                    sections.push(wire);
                }
            }
            ("context-out", RecipeNodeType::Pr) => {
                if let Some(schema) = target
                    .action_config
                    .as_ref()
                    .and_then(|cfg| cfg.input_schema.as_ref())
                {
                    let mut pr = format!(
                        "When your committed head is ready, hand it off by writing `cairn:~/{}` (mode `create`; use `patch` for a new head or revised description). Cairn opens or updates the pull request and reports the submitted head. The write does not end your session.",
                        schema.name
                    );
                    if let Some(schema) = &schema.schema {
                        pr.push_str("\n\n");
                        pr.push_str(&render_schema_fields(schema));
                    }
                    delivery.push(pr);
                }
            }
            ("context-out", RecipeNodeType::Artifact) => {
                if let Some(artifact) = &target.artifact_config {
                    let mut result = format!(
                        "Submit your result by writing `cairn:~/{}` (mode `create`; use `patch` to revise).",
                        artifact.name
                    );
                    if artifact.confirm_policy == ConfirmPolicy::User {
                        result.push_str(" The artifact waits for user confirmation before downstream work proceeds.");
                    }
                    if let Some(schema) = &artifact.schema {
                        result.push_str("\n\n");
                        result.push_str(&render_schema_fields(schema));
                    }
                    delivery.push(result);
                }
            }
            _ => {}
        }
    }
    if !delivery.is_empty() {
        let lead = if delivery.len() > 1 {
            "Complete both handoffs.\n\n"
        } else {
            ""
        };
        sections.push(format!("## Delivery\n\n{lead}{}", delivery.join("\n\n")));
    }
    if settings.review {
        if let Some(rounds) = snapshot
            .recipe
            .nodes
            .iter()
            .filter(|node| node.id != owner)
            .filter_map(|node| node.agent_config.as_ref())
            .find(|config| config.constraints.same_band_as.as_deref() == Some(owner))
            .and_then(|config| config.rounds)
        {
            sections.push(format!("## Review\n\nCairn routes your work to an independent reviewer for up to {rounds} review rounds. Address review findings in this session."));
        }
    }
    if legacy_flags && settings.has_addon("team") {
        sections.push("## Team\n\nExplore the work, delegate separable implementation to writable Build tasks, then review and integrate their results before handoff.".into());
    }
    sections.join("\n\n")
}

#[doc(hidden)]
pub fn build_contribution_section(
    target: &crate::models::ContributionTarget,
    adopted_tip: Option<&str>,
    role: &ContributionRole,
) -> String {
    let pr = target.display();
    let tip = match adopted_tip {
        Some(tip) => format!("the fork tip `{tip}`, as the operator's adopt acceptance fixed it"),
        None => "the fork tip the operator's adopt acceptance fixes".to_string(),
    };
    let mut section = format!(
        "## Upstream pull request\n\nThis execution stewards an existing upstream pull request, \
         {pr} (https://github.com/{upstream}/pull/{number}). Its head is `{head_repo}:{head_ref}` \
         on origin and its base is `{upstream}:{base}`. Your branch starts at {tip}; bring in \
         upstream's `{base}` by merging `{base}@upstream`, resolving any conflicts in the merge, \
         never by rebasing. Never open a PR and never write `cairn:~/create-pr`: the PR already \
         exists, and only the operator publishes to its head branch.",
        upstream = target.upstream_full_name,
        number = target.pr_number,
        head_repo = target.head_repository,
        head_ref = target.head_ref,
        base = target.base_ref,
    );
    let ends_round = match role {
        ContributionRole::EndsRound { reviewed } => {
            if *reviewed {
                section.push_str(
                    " Each round is reviewed before it is published: when the round's work is \
                     done, end your turn so the review that follows you reads your branch, and \
                     address what it reports. Cairn delivers each review verdict to you; after \
                     fixing findings, reply to the reviewer's message so it reviews again (that \
                     message is what starts a review round). File `update` only when the latest \
                     verdict approves your current head: Cairn refuses it otherwise, and any \
                     commit after the approval needs another review round unless only a \
                     proven-unchanged base replay moved the head. If review has reached its round \
                     limit, the refusal says to ask the issue's filer.",
                );
            }
            true
        }
        ContributionRole::Reviews => {
            section.push_str(
                " You review this round before the operator is asked to publish it. The round \
                 has no PR: your verdict (`cairn:~/verdict`) is its review record, and Cairn \
                 delivers it to the builder. The operator is asked to push only a head the latest \
                 verdict approves.",
            );
            false
        }
        ContributionRole::Other => false,
    };
    if ends_round {
        section.push_str(&format!(
            " End each round by filing `upstream_contribution` act `update`, which asks the \
             operator to fast-forward `{head_ref}` on origin to your branch's head: \
             write({{changes:[{{target:\"cairn://requests\",mode:\"append\",payload:{{kind:\"upstream_contribution\",act:\"update\",rationale:\"<what this round changed and why>\"}}}}]}}). \
             Then end your turn. The issue stays open between rounds while upstream reviews {pr}. \
             If `update` is refused because someone pushed to `{head_ref}` during the round, \
             merge it in with {call} (store-only, nothing is pushed), get the merged head \
             reviewed, then file `update` again.",
            head_ref = target.head_ref,
            call = crate::execution::contribution_branch::MERGE_ORIGIN_CALL,
        ));
    }
    section
}

fn build_cut_section(cut: &crate::models::UpstreamCut, builds: bool) -> String {
    use crate::upstream::fork_commit_trailer;
    let base = cut.upstream_branch.as_str();
    let landings: Vec<String> = cut
        .sources
        .iter()
        .map(|source| {
            format!(
                "- {} '{}': landing `{}`, read it at `cairn:@/vcs/diff?commit={}`; trailer `{}`",
                source.issue_ref,
                source.title,
                source.commit,
                source.commit,
                fork_commit_trailer(source)
            )
        })
        .collect();
    let mut section = format!(
        "## Contributing fork work upstream\n\nThis execution ports work that landed on the \
         fork's default branch onto upstream's `{base}`. The branch starts at upstream's tip \
         (`{base}@upstream`, a read-only base: it is never pushed to and never lands) and \
         catches up by replay. The landings it carries, oldest first:\n\n{}\n\nEvery commit \
         on the branch must be an ordinary commit (never a merge) whose message ends with one \
         `Cairn-Fork-Commit: <landing commit> <project>/<number>` line for each landing it \
         carries, and every landing above must be named by at least one commit. The PR step \
         verifies this and refuses the branch, naming each commit to fix, otherwise.",
        landings.join("\n")
    );
    if builds {
        section.push_str(
            " Port each landing's change onto upstream's code, adapting it where upstream \
             differs, and put its trailer line at the end of each `commit_msg` that carries it. \
             Finish as an ordinary build does, with `cairn:~/create-pr`: its title and body \
             become the contribution's description. The PR step does not open a pull request \
             on the fork; it files a contribution request for the operator, and pushes nothing. \
             It files once the latest review approves the branch's head: the operator writes \
             the fields the project reserves and accepts once, which pushes the branch to the \
             fork and opens the pull request. New commits after that need a new approval.",
        );
    } else {
        section.push_str(&format!(
            " Review the branch against upstream's `{base}`: it should carry exactly the work \
             of the landings above, with no fork-only changes beside it."
        ));
    }
    section
}

#[doc(hidden)]
pub enum ContributionRole {
    EndsRound { reviewed: bool },
    Reviews,
    Other,
}

fn resolve_contribution_section(
    orch: &Orchestrator,
    execution_id: &str,
    node_id: &str,
) -> Option<String> {
    let dbs = orch.db.clone();
    let execution_id = execution_id.to_string();
    let node_id = node_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_execution(&dbs, &execution_id)
            .await
            .map_err(|e| e.to_string())?;
        let Some(text) = db
            .query_opt_text(
                "SELECT snapshot FROM executions WHERE id = ?1",
                (execution_id.clone(),),
            )
            .await
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        let snapshot: crate::models::ExecutionSnapshot =
            serde_json::from_str(&text).map_err(|e| e.to_string())?;
        if let (None, Some(cut)) = (&snapshot.contribution, &snapshot.cut) {
            let feeds_pr = snapshot.recipe.edges.iter().any(|edge| {
                edge.edge_type == crate::models::RecipeEdgeType::Control
                    && edge.source_node_id == node_id
                    && snapshot.recipe.nodes.iter().any(|node| {
                        node.id == edge.target_node_id
                            && node.node_type == crate::models::RecipeNodeType::Pr
                    })
            });
            return Ok(Some(build_cut_section(cut, feeds_pr)));
        }
        let Some(target) = snapshot.contribution.as_ref() else {
            return Ok(None);
        };
        let control = |edge: &&crate::models::RecipeEdge| {
            edge.edge_type == crate::models::RecipeEdgeType::Control
        };
        let role = if crate::execution::branch_target::ends_contribution_round(&snapshot, &node_id)
        {
            ContributionRole::EndsRound {
                reviewed: snapshot
                    .recipe
                    .edges
                    .iter()
                    .filter(control)
                    .any(|edge| edge.source_node_id == node_id),
            }
        } else if snapshot
            .recipe
            .edges
            .iter()
            .filter(control)
            .filter(|edge| edge.target_node_id == node_id)
            .any(|edge| {
                crate::execution::branch_target::ends_contribution_round(
                    &snapshot,
                    &edge.source_node_id,
                )
            })
        {
            ContributionRole::Reviews
        } else {
            ContributionRole::Other
        };
        let adopted =
            cairn_db::storage::upstream_contributions::adopted_for_execution(&db, &execution_id)
                .await
                .map_err(|e| e.to_string())?
                .and_then(|act| act.new_head);
        Ok::<_, String>(Some(build_contribution_section(
            target,
            adopted.as_deref(),
            &role,
        )))
    })
    .ok()
    .flatten()
}

fn build_standing_node_section() -> String {
    "## Standing node\n\nThis node has no output artifact and never writes one — your recipe gives you no terminal contract, so there is nothing whose delivery would end the run. When a turn has nothing left to add, end it: the node settles idle and wakes again when something it is watching changes. The mission ends when the user closes the issue, not when you decide the work is done.".to_string()
}

fn resolve_instruction_prompt(orch: &Orchestrator, execution_id: &str, node_id: &str) -> String {
    let dbs = orch.db.clone();
    let execution_id = execution_id.to_string();
    let node_id = node_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_execution(&dbs, &execution_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            let execution_id = execution_id.clone();
            let node_id = node_id.clone();
            Box::pin(async move {
                crate::execution::jobs::resolve_instruction_prompt_conn(
                    conn,
                    &node_id,
                    &execution_id,
                )
                .await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or_default()
}

#[doc(hidden)]
pub fn render_schema_fields(schema_value: &serde_json::Value) -> String {
    let required: Vec<String> = schema_value
        .get("required")
        .and_then(|r| r.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let Some(props) = schema_value.get("properties").and_then(|p| p.as_object()) else {
        return String::new();
    };
    let mut out = String::from("Fields:\n");
    for key in cairn_models::wire::schema_order::property_order(schema_value) {
        let val = &props[key];
        let ty = val.get("type").and_then(|t| t.as_str()).unwrap_or("any");
        let desc = val
            .get("description")
            .and_then(|d| d.as_str())
            .unwrap_or("");
        let req = if required.iter().any(|r| r == key) {
            "required"
        } else {
            "optional"
        };
        let sep = if desc.is_empty() { "" } else { ": " };
        out.push_str(&format!("- `{key}` ({ty}, {req}){sep}{desc}\n"));
    }
    out
}

#[doc(hidden)]
pub fn build_ctx_self_section(
    targets: &[crate::models::OutputSchemaInfo],
    schema_dir: Option<&std::path::Path>,
) -> Option<String> {
    let entries: Vec<(String, serde_json::Value, bool)> = targets
        .iter()
        .filter_map(|t| {
            let name = t.artifact_name.clone()?;
            let schema =
                crate::output_schemas::resolve_output_schema(schema_dir, &t.schema).ok()?;
            let resume_gate = matches!(t.confirm_policy, crate::models::ConfirmPolicy::User);
            Some((name, schema, resume_gate))
        })
        .collect();
    if entries.is_empty() {
        return None;
    }

    let mut section = String::from(
        "## Living working documents\n\n\
         This node owns living working docs (e.g. a scratchpad or status board) \
         at `cairn:~/<name>`. Create one with `write` (mode `create`) and revise \
         it anytime with mode `patch` — this never ends your turn or advances \
         the workflow, so keep it current as you go.\n\n\
         Your living documents:\n\n",
    );
    for (name, schema_value, resume_gate) in &entries {
        section.push_str(&format!("### `cairn:~/{name}`\n\n"));
        if *resume_gate {
            section.push_str(&format!(
                "This document is a resume gate. Writing `cairn:~/{name}` puts that version in front of this issue's gate owner (the thread or node coordinating it, or the operator), and your `write` call waits for the answer. It returns `confirmed` with the version, or `changes_requested` with their message in your briefing; revise and write again, and the new version waits the same way. Your session continues either way: this document does not end your turn. Write it on its own, not in a call with other waiting appends.\n\n"
            ));
        }
        let fields = render_schema_fields(schema_value);
        if !fields.is_empty() {
            section.push_str(&fields);
            section.push('\n');
        }
    }
    Some(section)
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn build_orientation_block(
    home_uri: &str,
    project_key: Option<&str>,
    repo_root: Option<&str>,
    base_branch: Option<&str>,
    scratch_dir: Option<&str>,
    model: Option<&str>,
    placement_default: Option<&str>,
    compile_advisory: Option<&str>,
    merge_authority: Option<&str>,
) -> String {
    let mut out = String::from("## Orientation\n\nFor this run:\n\n");
    out.push_str("- Working directory: the checkout your commands, terminals, and REPLs share\n");
    out.push_str(&format!(
        "- Node (home URI): `{}` \u{2014} `cairn:~/` resolves here\n",
        home_uri
    ));
    if let Some(key) = project_key {
        out.push_str(&format!("- Project: `{}`\n", key));
    }
    if let Some(root) = repo_root {
        out.push_str(&format!(
            "- Repository: `{}` \u{2014} the project's own checkout on this machine, read-only for agents and not where your commands run; do not `cd` here\n",
            root
        ));
    }
    if let Some(branch) = base_branch {
        out.push_str(&format!("- Base branch: `{}`\n", branch));
    }
    if let Some(line) = merge_authority {
        out.push_str(&format!("- {line}\n"));
    }
    if let Some(line) = compile_advisory {
        out.push_str(&format!("- {line}\n"));
    }
    if let Some(line) = placement_default {
        out.push_str(&format!("- {line}\n"));
    }
    // WHY: deliberately names no OS: the machine serving a job's batches is
    // chosen at placement and can change, so any platform named here goes stale.
    out.push_str(
        "- Platform: not fixed \u{2014} each batch runs on whichever executor serves it, so check `uname -sm` in a batch before relying on OS-specific commands\n",
    );
    if let Some(model) = model {
        out.push_str(&format!("- Model: `{}`\n", model));
    }
    if let Some(dir) = scratch_dir {
        out.push_str(&format!(
            "- Job folder: `{dir}`, on the machine that runs Cairn. If you are told your working directory ends in `{start}`, that is only the empty folder your client starts in; nothing of yours is there and you cannot write it\n",
            start = cairn_common::agent_start::SHOWN_AS,
        ));
        // WHY: deliberately symbolic: commands run in the run's environment, not
        // beside the CLI process, so an absolute path here would name one they
        // cannot see.
        out.push_str(
            "- Scratch: `$TMPDIR` \u{2014} this node's working space for data you produce, shared with its sub-agent tasks, synced to whichever machine runs a batch, terminal, or REPL, and kept until this issue resolves (or this thread closes). Read and edit synced files through `cairn:~/scratch` without launching an executor. It is not a record, so a task's results belong in what it returns. Up to 512 MiB travels unless `.cairn/config.yaml` sets `scratch.ceilingMiB`, never `node_modules`, `.venv`, `target` or nested git repositories, and any other host path is a fact about one machine\n",
        );
    }
    out
}

#[doc(hidden)]
pub fn build_project_checks_section(
    checks: &std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
) -> Option<String> {
    if checks.is_empty() {
        return None;
    }

    let mut entries: Vec<_> = checks.iter().collect();
    entries.sort_by_key(|(path, _)| *path);

    let mut out = String::from("## Project checks\n\n");
    out.push_str(
        "Configured checks from the selected project configuration, run automatically on a cadence:\n\n\
         - `when: write` checks run right after each source-touching commit; their verdicts \
         (with test counts) are appended to the committing tool result.\n\
         - `when: review` checks run in the background at every turn-end, re-running the \
         fuller suites. A failing turn-end check wakes this session with the results inlined; \
         passing results ride along passively into your next turn. Once you have handed off, \
         the wave on your handed-off head is also sent to your reviewer, green or red, so a \
         reviewer gating a merge on it is woken rather than left to poll your checks.\n",
    );
    if checks
        .values()
        .any(|check| check.when == crate::config::project_settings::CheckWhen::Handoff)
    {
        out.push_str(
            "- `when: handoff` checks run once per handoff: writing or patching your PR artifact \
             files one lane per suite at your branch head, and nothing else runs them on your \
             branch. Until then `/checks` reads them as `runs at handoff`; a check request runs \
             one sooner.\n",
        );
    }
    if checks
        .values()
        .any(|check| check.when == crate::config::project_settings::CheckWhen::Batch)
    {
        out.push_str(
            "- `when: batch` checks run on the pull request that lands a batch when the project \
             has Batched Merge on, and at handoff, like `when: handoff`, when it is off. `/checks` \
             says which applies to your branch; a check request runs one here either way.\n",
        );
    }
    if checks
        .values()
        .any(|check| check.when == crate::config::project_settings::CheckWhen::Main)
    {
        out.push_str(
            "- `when: main` checks never run on your branch: they run on the default branch \
             after merges, and a check request (below) answers one on demand.\n",
        );
    }
    out.push_str(
        "\n\
         Trust the cadence: a green verdict with a test count covers the diff, so the per-suite \
         commands exist for iterating on a failure a check surfaced, not for re-verifying a \
         finished diff. When a suite verdict on another revision is genuinely the question — is \
         this red already on the base, is there a baseline for whoever comes next — \
         a check request answers it and records the observation through the same trusted \
         path: `write` an append of `{suite, revision?, executor?}` to `cairn:~/checks`. Then \
         either end your turn and the request's outcome wakes you when it settles (no call \
         needed), or stay in the turn with \
         `run({commands:[{waitFor:{kind:\"checks\",ref:\"<request URI>\",on:\"verdict\"}}]})`, \
         which holds no batch, slot or branch while it waits (`cairn check run` files the same \
         request from a shell and exits). A request waits behind every other kind of work, so \
         under load it can wait an hour or more; a suite you run in a shell answers only for \
         that shell. What checks do NOT cover: visual UI verification, which a \
         screenshot or the browser gives you. A dev instance boots empty (no projects, accounts or remote \
         executors), so reserve it for native desktop, Tauri IPC and live-boot behavior; \
         backend flows belong in in-process integration tests.\n\n",
    );
    for (name, check) in entries {
        out.push_str(&format!(
            "- **{}**: `{}` (policy: `{}`, when: `{}`)\n",
            name,
            check.command,
            check.policy.as_str(),
            check.when.as_str()
        ));
    }
    Some(out)
}

#[doc(hidden)]
pub fn build_available_terminals_section(
    terminal_commands: &[crate::models::TerminalCommand],
) -> Option<String> {
    if terminal_commands.is_empty() {
        return None;
    }
    let mut out = String::from("## Available Terminals\n\n");
    out.push_str(
        "The project's named/suggested terminals. Create one with a `write` to its terminal URI \
         (`cairn:~/terminal/<slug>` for a node terminal, `cairn://p/PROJECT/terminal/<slug>` for a \
         project terminal), passing the command in the payload. You may also create ad-hoc \
         terminals with any command.\n\n",
    );
    for tc in terminal_commands {
        out.push_str(&format!("- **{}**: `{}`\n", tc.name, tc.command));
    }
    let first = &terminal_commands[0];
    let slug = {
        let from_name = crate::execution::terminal_slug::slugify(&first.name);
        if from_name.is_empty() {
            crate::execution::terminal_slug::slugify_command(&first.command)
        } else {
            from_name
        }
    };
    out.push_str(&format!(
        "\nExample:\n`write({{changes:[{{target:\"cairn:~/terminal/{slug}\", mode:\"create\", payload:{{command:\"{}\"}}}}]}})`\n",
        first.command
    ));
    Some(out)
}

#[doc(hidden)]
pub struct PromptMessage {
    #[doc(hidden)]
    pub rowid: i64,
    #[doc(hidden)]
    pub sender_name: String,
    #[doc(hidden)]
    pub content: String,
    #[doc(hidden)]
    pub created_at: i64,
}

struct PeerAgent {
    node_name: String,
    status: String,
    uri: String,
}

#[doc(hidden)]
pub const MESSAGING_CONTEXT_LOG_TARGET: &str = "cairn::messaging_context";

#[derive(Default)]
struct MessagingParts {
    peers: Option<Vec<PeerAgent>>,
    recent: Option<Vec<PromptMessage>>,
    references: Option<String>,
}

#[doc(hidden)]
pub fn cited_messages_text(recent: &[PromptMessage]) -> String {
    recent
        .iter()
        .filter(|msg| msg.sender_name != SYSTEM_SENDER)
        .map(|msg| cairn_common::references::without_references_block(&msg.content))
        .collect::<Vec<_>>()
        .join("\n\n")
}

#[doc(hidden)]
pub async fn messaging_part<T>(
    run_id: &str,
    part: &str,
    gather: impl std::future::Future<Output = Result<T, String>>,
) -> Option<T> {
    use futures_util::FutureExt;
    let error = match std::panic::AssertUnwindSafe(gather).catch_unwind().await {
        Ok(Ok(value)) => return Some(value),
        Ok(Err(error)) => error,
        Err(payload) => format!(
            "panicked: {}",
            cairn_core_base::storage::panic_message(&*payload)
        ),
    };
    log::warn!(
        target: MESSAGING_CONTEXT_LOG_TARGET,
        "Messaging context for run {run_id}: {part} left out: {error}"
    );
    None
}

async fn gather_messaging_parts(
    orch: &Orchestrator,
    project_key: &str,
    issue_id: Option<&str>,
    run_id: &str,
) -> MessagingParts {
    let Some(db) = messaging_part(run_id, "owning database", async {
        cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
            .await
            .map_err(|e| e.to_string())
    })
    .await
    else {
        return MessagingParts::default();
    };

    let peers = match issue_id {
        Some(issue_id) => {
            let (project_key, issue_id, current_run_id) = (
                project_key.to_string(),
                issue_id.to_string(),
                run_id.to_string(),
            );
            messaging_part(run_id, "active peers", async {
                db.read(|conn| {
                    Box::pin(async move {
                        find_peer_agents(conn, &project_key, &issue_id, &current_run_id).await
                    })
                })
                .await
                .map_err(|e| e.to_string())
            })
            .await
        }
        None => Some(Vec::new()),
    };

    let current_run_id = run_id.to_string();
    let catch_up = messaging_part(run_id, "recent messages", async {
        db.read(|conn| {
            Box::pin(async move {
                let (session_id, job_id) =
                    session_and_job_id_for_run(conn, &current_run_id).await?;
                let channels = match job_id.as_deref() {
                    Some(job_id) => injected_channels_for_job(conn, job_id).await?,
                    None => InjectedChannels::None,
                };
                let cursor = match session_id.as_deref() {
                    Some(sid) => read_channel_cursor(conn, sid).await?,
                    None => None,
                };
                let recent =
                    recent_messages_for_run(conn, &channels, job_id.as_deref(), cursor, 20, true)
                        .await?;
                Ok((session_id, recent))
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
    .await;
    let Some((session_id, recent)) = catch_up else {
        return MessagingParts {
            peers,
            recent: None,
            references: None,
        };
    };

    if let (Some(session_id), Some(max_rowid)) = (session_id, recent.iter().map(|m| m.rowid).max())
    {
        messaging_part(run_id, "channel cursor advance", async {
            db.write(|conn| {
                let session_id = session_id.clone();
                Box::pin(async move { advance_channel_cursor(conn, &session_id, max_rowid).await })
            })
            .await
            .map_err(|e| e.to_string())
        })
        .await;
    }

    let cited = cited_messages_text(&recent);
    let references = if cairn_common::references::cited_resource_uris(&cited).is_empty() {
        None
    } else {
        messaging_part(run_id, "references", async {
            Ok(orch.resources().references_block(orch, &cited).await)
        })
        .await
        .flatten()
    };

    MessagingParts {
        peers,
        recent: Some(recent),
        references,
    }
}

#[doc(hidden)]
pub fn build_messaging_context(
    orch: &Orchestrator,
    project_key: &str,
    issue_id: Option<&str>,
    current_run_id: &str,
) -> String {
    let orch = orch.clone();
    let project_key = project_key.to_string();
    let issue_id = issue_id.map(str::to_string);
    let run_id = current_run_id.to_string();
    let parts = run_db_blocking(move || async move {
        Ok(gather_messaging_parts(&orch, &project_key, issue_id.as_deref(), &run_id).await)
    })
    .unwrap_or_else(|error| {
        log::warn!(
            target: MESSAGING_CONTEXT_LOG_TARGET,
            "Messaging context for run {current_run_id}: every part left out: {error}"
        );
        MessagingParts::default()
    });
    render_messaging_section(parts)
}

fn render_messaging_section(parts: MessagingParts) -> String {
    let MessagingParts {
        peers,
        recent,
        references,
    } = parts;
    fn nothing_to_say<T>(part: &Option<Vec<T>>) -> bool {
        part.as_ref().is_some_and(Vec::is_empty)
    }
    if nothing_to_say(&peers) && nothing_to_say(&recent) {
        return String::new();
    }

    let mut out = String::from("## Agent Messaging\n\n");
    out.push_str(
        "You can communicate with other agents using `write` with message-channel URIs.\n",
    );
    out.push_str("Messages sent to the issue channel are visible to all agents on the issue.\n");
    out.push_str(
        "Direct messages go to a specific agent via their URI and auto-resume them if idle. \
         To reach several agents with one message, name the others in `cc` \
         (`payload:{content, cc:[\"<uri>\"]}`): each is woken under its own mutes and sees who \
         else got it, and a reply reaches only the address it names.\n\n",
    );

    match &peers {
        None => out.push_str(
            "_Active peers could not be read this turn; the issue lists its agents._\n\n",
        ),
        Some(peers) if peers.is_empty() => {}
        Some(peers) => {
            out.push_str("### Active Peers\n\n");
            for peer in peers {
                out.push_str(&format!(
                    "- **{}** ({}) - `{}`\n",
                    peer.node_name, peer.status, peer.uri
                ));
            }
            out.push('\n');
        }
    }

    let Some(recent) = recent else {
        out.push_str(
            "_Recent messages could not be read this turn, so any sent to you are missing \
             here; read the issue's `/messages` to catch up._\n",
        );
        return out;
    };
    if !recent.is_empty() {
        let clock = crate::clock::host();
        out.push_str(&format!(
            "### Recent Messages ({})\n\n",
            clock.timezone_name()
        ));
        let mut previous_local_date = None;
        for msg in &recent {
            let (stamp, local_date) = clock
                .message_stamp(msg.created_at, previous_local_date)
                .unwrap_or_else(|| ("??:??:??".to_string(), chrono::NaiveDate::MIN));
            previous_local_date = Some(local_date);
            out.push_str(&format!(
                "[{}] {}: {}\n",
                stamp, msg.sender_name, msg.content
            ));
        }
        if let Some(block) = references {
            out.push('\n');
            out.push_str(&block);
            out.push('\n');
        }
    }

    out
}

#[doc(hidden)]
pub fn compose_user_message_at(
    prompt: &str,
    messaging: &str,
    clock: &crate::clock::HostClock,
    now: chrono::DateTime<chrono::Utc>,
) -> String {
    let content = match (prompt.is_empty(), messaging.is_empty()) {
        (_, true) => prompt.to_string(),
        (true, false) => messaging.to_string(),
        (false, false) => format!("{prompt}\n\n{messaging}"),
    };
    if content.is_empty()
        || prompt.lines().next().is_some_and(|line| {
            line.starts_with('[') && line.ends_with(']') && line.contains(" — resumed")
        })
    {
        content
    } else {
        format!("{}\n\n{content}", clock.initial_turn_prefix(now))
    }
}

fn compose_user_message(prompt: &str, messaging: &str) -> String {
    compose_user_message_at(prompt, messaging, crate::clock::host(), chrono::Utc::now())
}

async fn issue_key(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_key: &str,
    issue_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT number
             FROM issues
             WHERE id = ?1",
            (issue_id,),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| row.i64(0).map(|n| format!("{}/{}", project_key, n)))
        .transpose()
}

async fn find_peer_agents(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_key: &str,
    issue_id: &str,
    current_run_id: &str,
) -> DbResult<Vec<PeerAgent>> {
    let mut current_rows = conn
        .query(
            "SELECT job_id
             FROM runs
             WHERE id = ?1",
            (current_run_id,),
        )
        .await?;
    let current_job_id = current_rows
        .next()
        .await?
        .map(|row| row.opt_text(0))
        .transpose()?
        .flatten();

    let mut rows = conn
        .query(
            "SELECT jobs.id, jobs.node_name, jobs.uri_segment, jobs.status, executions.seq,
                    parent_jobs.uri_segment AS parent_uri_segment
             FROM jobs
             LEFT JOIN executions ON jobs.execution_id = executions.id
             LEFT JOIN jobs AS parent_jobs ON jobs.parent_job_id = parent_jobs.id
             WHERE jobs.issue_id = ?1
               AND jobs.status != 'pending'",
            (issue_id,),
        )
        .await?;

    let mut peers = Vec::new();
    let issue_number = issue_key(conn, project_key, issue_id)
        .await?
        .and_then(|key| key.rsplit('/').next().and_then(|n| n.parse::<i32>().ok()));
    let Some(issue_number) = issue_number else {
        return Ok(peers);
    };

    let mut listed = Vec::new();
    while let Some(row) = rows.next().await? {
        let job_id = row.text(0)?;
        if current_job_id.as_deref() == Some(job_id.as_str()) {
            continue;
        }
        let node_name = row.opt_text(1)?.unwrap_or_else(|| "unknown".to_string());
        let uri_segment = row.opt_text(2)?;
        let status = row.text(3)?;
        let exec_seq = row.opt_i64(4)?.map(|n| n as i32).unwrap_or(1);
        let parent_uri_segment = row.opt_text(5)?;
        let Some(uri_segment) = uri_segment else {
            continue;
        };
        let uri = cairn_uri::build_job_base_uri(
            project_key,
            issue_number,
            exec_seq,
            &uri_segment,
            parent_uri_segment.as_deref(),
        );
        listed.push((
            job_id,
            parent_uri_segment.is_some(),
            PeerAgent {
                node_name,
                status,
                uri,
            },
        ));
    }
    drop(rows);
    for (job_id, is_task, mut peer) in listed {
        if is_task {
            if let Some(home) =
                cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &job_id).await?
            {
                peer.uri = home;
            }
        }
        peers.push(peer);
    }
    Ok(peers)
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum InjectedChannels {
    None,
    Issue {
        project_key: String,
        issue_key: String,
    },
}

#[doc(hidden)]
pub async fn injected_channels_for_job(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<InjectedChannels> {
    let mut rows = conn
        .query(
            "SELECT p.key, i.number
             FROM jobs j
             JOIN issues i ON i.id = j.issue_id
             JOIN projects p ON p.id = i.project_id
             WHERE j.id = ?1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(InjectedChannels::None);
    };
    let project_key = row.text(0)?;
    let number = row.i64(1)?;
    Ok(InjectedChannels::Issue {
        issue_key: format!("{project_key}/{number}"),
        project_key,
    })
}

#[doc(hidden)]
pub const SYSTEM_SENDER: &str = "system";

// WHY: one statement per channel, pinned with `INDEXED BY`: under an `OR` of
// both channels Turso planned through `channel_type` alone and walked every
// message of that type in the workspace, and a later index can flip the plan
// again. Turso cannot seek the trailing rowid, so `rowid > ?3` filters the walk
// rather than bounding it, and the exclusions are primary-key probes because
// an `IN (SELECT ...)` under `OR` is rebuilt for every row.
#[doc(hidden)]
pub const CHANNEL_MESSAGES_SQL: &str = "SELECT rowid, sender_name, content, created_at
     FROM messages INDEXED BY idx_messages_channel_seq
     WHERE channel_type = ?1 AND channel_id = ?2
       AND rowid > ?3
       AND (?4 = 1 OR sender_name != 'system')
       AND NOT EXISTS (SELECT 1 FROM runs r
                        WHERE r.id = messages.sender_run_id AND r.job_id = ?5)
       AND NOT EXISTS (SELECT 1 FROM message_recipients mr
                        WHERE mr.message_id = 'issue-channel:' || messages.id
                          AND mr.recipient_job_id = ?5)
     ORDER BY rowid DESC
     LIMIT ?6";

#[doc(hidden)]
pub const ISSUE_CHANNEL_COPY_PREFIX: &str = "issue-channel:";

#[doc(hidden)]
pub async fn recent_messages_for_run(
    conn: &cairn_core_base::storage::TrackedConnection,
    channels: &InjectedChannels,
    exclude_job_id: Option<&str>,
    cursor: Option<i64>,
    limit: i64,
    include_system: bool,
) -> DbResult<Vec<PromptMessage>> {
    let channels = match channels {
        InjectedChannels::None => return Ok(Vec::new()),
        InjectedChannels::Issue {
            project_key,
            issue_key,
        } => [("project", project_key), ("issue", issue_key)],
    };
    let cursor = cursor.unwrap_or(0);
    let mut messages = Vec::new();
    for (channel_type, channel_id) in channels {
        let mut rows = conn
            .query(
                CHANNEL_MESSAGES_SQL,
                params![
                    channel_type,
                    channel_id.as_str(),
                    cursor,
                    i64::from(include_system),
                    exclude_job_id,
                    limit
                ],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            messages.push(PromptMessage {
                rowid: row.i64(0)?,
                sender_name: row.text(1)?,
                content: row.text(2)?,
                created_at: row.i64(3)?,
            });
        }
    }
    messages.sort_unstable_by_key(|message| std::cmp::Reverse(message.rowid));
    messages.truncate(usize::try_from(limit).unwrap_or(0));
    messages.reverse();
    Ok(messages)
}

#[doc(hidden)]
pub async fn pending_channel_messages_for_job(
    db: &LocalDb,
    job_id: &str,
    limit: i64,
) -> DbResult<Vec<PromptMessage>> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let Some(session_id) = current_channel_session(conn, &job_id).await? else {
                return Ok(Vec::new());
            };
            pending_channel_messages_conn(conn, &job_id, &session_id, limit).await
        })
    })
    .await
}

async fn current_channel_session(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| row.opt_text(0))
        .transpose()
        .map(Option::flatten)
}

async fn pending_channel_messages_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    session_id: &str,
    limit: i64,
) -> DbResult<Vec<PromptMessage>> {
    let channels = injected_channels_for_job(conn, job_id).await?;
    if channels == InjectedChannels::None {
        return Ok(Vec::new());
    }
    let cursor = read_channel_cursor(conn, session_id).await?;
    recent_messages_for_run(conn, &channels, Some(job_id), cursor, limit, false).await
}

pub(crate) async fn dismiss_channel_message_for_job_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    rowid: i64,
) -> DbResult<bool> {
    let Some(session_id) = current_channel_session(conn, job_id).await? else {
        return Ok(false);
    };
    if !pending_channel_messages_conn(conn, job_id, &session_id, 20)
        .await?
        .iter()
        .any(|message| message.rowid == rowid)
    {
        return Ok(false);
    }
    advance_channel_cursor(conn, &session_id, rowid).await?;
    Ok(true)
}

async fn session_and_job_id_for_run(
    conn: &cairn_core_base::storage::TrackedConnection,
    run_id: &str,
) -> DbResult<(Option<String>, Option<String>)> {
    let mut rows = conn
        .query(
            "SELECT session_id, job_id FROM runs WHERE id = ?1",
            params![run_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok((row.opt_text(0)?, row.opt_text(1)?)),
        None => Ok((None, None)),
    }
}

#[doc(hidden)]
pub async fn read_channel_cursor(
    conn: &cairn_core_base::storage::TrackedConnection,
    session_id: &str,
) -> DbResult<Option<i64>> {
    let mut rows = conn
        .query(
            "SELECT channel_cursor_rowid FROM sessions WHERE id = ?1",
            params![session_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_i64(0),
        None => Ok(None),
    }
}

#[doc(hidden)]
pub async fn advance_channel_cursor(
    conn: &cairn_core_base::storage::TrackedConnection,
    session_id: &str,
    rowid: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE sessions
            SET channel_cursor_rowid = ?2
          WHERE id = ?1
            AND (channel_cursor_rowid IS NULL OR ?2 > channel_cursor_rowid)",
        params![session_id, rowid],
    )
    .await?;
    Ok(())
}

pub fn insert_error_event(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    error_message: &str,
) {
    let turn_id = crate::orchestrator::lifecycle::live_turn_id_for_run(orch, run_id);
    insert_error_event_on_turn(orch, run_id, session_id, turn_id, error_message);
}

pub(crate) fn insert_error_event_on_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    turn_id: Option<String>,
    error_message: &str,
) {
    let event = turn_error_event(run_id, session_id, turn_id, error_message);
    let insert_result = run_db_blocking(|| async {
        let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?;
        db.write(|conn| {
            let event = event.clone();
            Box::pin(async move {
                crate::transcripts::stream_store::insert_event_conn(conn, &event).await
            })
        })
        .await
        .map_err(|error| error.to_string())
    });
    if let Err(error) = insert_result {
        log::error!("Failed to store system:error event for run {run_id}: {error}");
        return;
    }
    publish_turn_error_event(orch, run_id, session_id);
}

pub(crate) fn publish_turn_error_event(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
) {
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::event_db_change_for_run(orch.db.local.clone(), run_id, session_id, "insert"),
    );
}

pub(crate) fn turn_error_event(
    run_id: &str,
    session_id: Option<&str>,
    turn_id: Option<String>,
    error_message: &str,
) -> crate::transcripts::stream_store::EventInsert {
    let now = chrono::Utc::now().timestamp() as i32;
    let session_id = session_id.map(str::to_string);
    let transcript_event = TranscriptEvent {
        event_type: "system:error".to_string(),
        session_id: session_id.clone(),
        parent_tool_use_id: None,
        content: Some(error_message.to_string()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: true,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(serde_json::json!({"error": error_message})),
    };
    crate::transcripts::stream_store::EventInsert {
        selected_model: None,
        id: ids::mint_child(run_id),
        run_id: run_id.to_string(),
        session_id,
        timestamp: now,
        event_type: "system:error".to_string(),
        data: transcript_event.observed().to_event_json(),
        parent_tool_use_id: None,
        created_at: now,
        input_tokens: None,
        cache_read_tokens: None,
        cache_create_tokens: None,
        output_tokens: None,
        thinking_tokens: None,
        turn_id,
        cost_usd: None,
    }
}

#[allow(dead_code)]
pub fn extract_session_id(event: &ClaudeEvent) -> Option<String> {
    match event {
        ClaudeEvent::System { session_id, .. } => Some(session_id.clone()),
        ClaudeEvent::User { session_id, .. } => Some(session_id.clone()),
        ClaudeEvent::Assistant { session_id, .. } => Some(session_id.clone()),
        ClaudeEvent::Result { session_id, .. } => Some(session_id.clone()),
        ClaudeEvent::StreamEvent { session_id, .. } => Some(session_id.clone()),
        ClaudeEvent::ControlResponse { .. } => None,
        ClaudeEvent::RateLimitEvent { .. } | ClaudeEvent::Unknown => None,
    }
}

// WHY: the residence is also the agent's `$TMPDIR`, so Cairn's own files get a
// subdirectory apart from whatever the agent's tooling leaves there.
const PROMPT_DIR: &str = "prompts";

// WHY: the residence is the one place the host can write and the fenced spawn
// can read (`SandboxPolicy::grant_tmpdir`), and it honours `CAIRN_HOME`; a
// prompt outside it fails with `EPERM` whenever the host itself runs fenced.
#[doc(hidden)]
pub fn system_prompt_file_path(residence: &Path, run_id: &str) -> PathBuf {
    residence.join(PROMPT_DIR).join(format!("{run_id}.md"))
}

#[doc(hidden)]
pub fn system_prompt_placement(
    residence: &Path,
    run_id: &str,
    content: String,
) -> cairn_models::interface::session::PlacedFile {
    let file_path = system_prompt_file_path(residence, run_id);
    cairn_models::interface::session::PlacedFile {
        dir: file_path
            .parent()
            .unwrap_or(residence)
            .to_string_lossy()
            .into_owned(),
        name: file_path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default(),
        contents: content,
    }
}

#[doc(hidden)]
pub const SEGMENT_KIND_CAIRN: &str = "cairn";
#[doc(hidden)]
pub const SEGMENT_KIND_WORKSPACE: &str = "workspace";
#[doc(hidden)]
pub const SEGMENT_KIND_PREFERENCES: &str = "preferences";
#[doc(hidden)]
pub const SEGMENT_KIND_PROJECT: &str = "project";
#[doc(hidden)]
pub const SEGMENT_KIND_AGENT: &str = "agent";
use cairn_core_base::archival::SEGMENT_KIND_DYNAMIC;

#[derive(Debug, Clone)]
pub struct PromptSegment {
    #[doc(hidden)]
    pub kind: &'static str,
    #[doc(hidden)]
    pub text: String,
}

impl PromptSegment {
    #[doc(hidden)]
    pub fn new(kind: &'static str, text: impl Into<String>) -> Self {
        Self {
            kind,
            text: text.into(),
        }
    }
}

#[doc(hidden)]
pub fn assemble_prompt_segments(
    cairn: &str,
    workspace: Option<&str>,
    preferences: Option<&str>,
    project: Option<&str>,
    agent: Option<&str>,
    dynamic_tail: Option<&str>,
) -> Vec<PromptSegment> {
    let mut segments: Vec<PromptSegment> = Vec::new();
    macro_rules! lead {
        () => {
            if segments.is_empty() {
                ""
            } else {
                "\n\n"
            }
        };
    }

    segments.push(PromptSegment::new(
        SEGMENT_KIND_CAIRN,
        format!("{}{}", lead!(), cairn),
    ));
    if let Some(ws) = workspace.filter(|content| !content.trim().is_empty()) {
        segments.push(PromptSegment::new(
            SEGMENT_KIND_WORKSPACE,
            format!("{}## Workspace Instructions\n\n{}", lead!(), ws.trim()),
        ));
    }
    if let Some(preferences) = preferences.filter(|content| !content.trim().is_empty()) {
        segments.push(PromptSegment::new(
            SEGMENT_KIND_PREFERENCES,
            format!(
                "{}## Project Preferences\n\n{}",
                lead!(),
                preferences.trim()
            ),
        ));
    }
    if let Some(proj) = project.filter(|content| !content.trim().is_empty()) {
        segments.push(PromptSegment::new(
            SEGMENT_KIND_PROJECT,
            format!("{}## Project Instructions\n\n{}", lead!(), proj.trim()),
        ));
    }
    if let Some(agent) = agent.filter(|content| !content.trim().is_empty()) {
        let lead = lead!();
        match dynamic_tail.filter(|tail| !tail.is_empty() && agent.ends_with(*tail)) {
            Some(tail) => {
                let head = &agent[..agent.len() - tail.len()];
                segments.push(PromptSegment::new(
                    SEGMENT_KIND_AGENT,
                    format!("{lead}{head}"),
                ));
                segments.push(PromptSegment::new(SEGMENT_KIND_DYNAMIC, tail.to_string()));
            }
            None => {
                segments.push(PromptSegment::new(
                    SEGMENT_KIND_AGENT,
                    format!("{lead}{agent}"),
                ));
            }
        }
    }
    segments
}

#[doc(hidden)]
pub fn recorded_prompt_segments(data: &str) -> Option<Vec<PromptSegment>> {
    let event: serde_json::Value = serde_json::from_str(data).ok()?;
    let content = event.get("content")?.as_str()?;
    let raw = event.get("raw")?;
    if raw.get("hash")?.as_str()? != sha256_hex(content) {
        return None;
    }
    let mut segments = Vec::new();
    let mut at = 0usize;
    for span in raw.get("segments")?.as_array()? {
        let kind = match span.get("kind")?.as_str()? {
            SEGMENT_KIND_CAIRN => SEGMENT_KIND_CAIRN,
            SEGMENT_KIND_WORKSPACE => SEGMENT_KIND_WORKSPACE,
            SEGMENT_KIND_PREFERENCES => SEGMENT_KIND_PREFERENCES,
            SEGMENT_KIND_PROJECT => SEGMENT_KIND_PROJECT,
            SEGMENT_KIND_AGENT => SEGMENT_KIND_AGENT,
            SEGMENT_KIND_DYNAMIC => SEGMENT_KIND_DYNAMIC,
            _ => return None,
        };
        let offset = usize::try_from(span.get("byteOffset")?.as_u64()?).ok()?;
        let len = usize::try_from(span.get("byteLen")?.as_u64()?).ok()?;
        if offset != at {
            return None;
        }
        segments.push(PromptSegment::new(
            kind,
            content.get(offset..offset.checked_add(len)?)?,
        ));
        at += len;
    }
    (at == content.len() && !segments.is_empty()).then_some(segments)
}

#[doc(hidden)]
pub fn flatten_prompt_segments(segments: &[PromptSegment]) -> String {
    segments.iter().map(|s| s.text.as_str()).collect()
}

#[doc(hidden)]
pub fn base_instructions_from_segments(segments: &[PromptSegment]) -> String {
    segments
        .iter()
        .filter(|s| {
            s.kind == SEGMENT_KIND_CAIRN
                || s.kind == SEGMENT_KIND_WORKSPACE
                || s.kind == SEGMENT_KIND_PREFERENCES
                || s.kind == SEGMENT_KIND_PROJECT
        })
        .map(|s| s.text.as_str())
        .collect()
}

#[doc(hidden)]
pub fn developer_instructions_from_segments(segments: &[PromptSegment]) -> Option<String> {
    let combined: String = segments
        .iter()
        .filter(|s| s.kind == SEGMENT_KIND_AGENT || s.kind == SEGMENT_KIND_DYNAMIC)
        .map(|s| s.text.as_str())
        .collect();
    if combined.trim().is_empty() {
        None
    } else {
        Some(combined)
    }
}

#[doc(hidden)]
pub fn cleanup_prompt_file(residence: &Path, run_id: &str) {
    let file_path = system_prompt_file_path(residence, run_id);
    if file_path.exists() {
        if let Err(e) = fs::remove_file(&file_path) {
            log::warn!("Failed to remove prompt file {:?}: {}", file_path, e);
        } else {
            log::debug!("Cleaned up prompt file {:?}", file_path);
        }
    }
}

struct LaunchLibrary {
    project_settings: Option<crate::config::project_settings::ProjectSettingsFile>,
    config_diagnostic: Option<String>,
    external_mcp_refused: bool,
    mcp_reach: cairn_domain::AgentReach,
    roots: cairn_config::library::LibraryRoots,
    contextual_policy: Option<crate::config::contextual_packages::ContextualPackagesConfig>,
    available_agents: Vec<(String, String)>,
    prompt_profile: crate::system_prompt::PromptProfile,
}

impl LaunchLibrary {
    fn authoring(&self) -> bool {
        self.prompt_profile == crate::system_prompt::PromptProfile::Authoring
    }
}

fn load_launch_library(
    orch: &Orchestrator,
    project_id: Option<&str>,
    run_id: &str,
) -> Result<LaunchLibrary, String> {
    let project_source = project_id
        .map(|project_id| orch.project_source_context(project_id))
        .transpose()?;
    let session_library =
        cairn_core_base::library_roots::roots(&orch.config_dir, project_source.as_ref());
    let mut external_mcp_refused = false;
    let (project_settings, mut config_diagnostic) = match project_source
        .as_ref()
        .map(|source| source.live_config(&orch.config_dir)?.settings_in_force())
        .transpose()
    {
        Ok(settings) => (settings, None),
        Err(error) => {
            external_mcp_refused = crate::config::mcp_servers::project_mcp_servers_in_force(
                &orch.config_dir,
                project_source.as_ref(),
            )
            .is_err();
            let servers = if external_mcp_refused {
                "External MCP servers"
            } else {
                "Project MCP servers"
            };
            let diagnostic = format!(
                "Cairn could not load the project config. {servers}, contextual packages and model defaults are unavailable until it can be read: {error}"
            );
            (None, Some(diagnostic))
        }
    };
    let mut contextual_policy = config_diagnostic
        .is_none()
        .then(|| cairn_core_base::library_roots::contextual_policy(project_settings.as_ref()));
    if let (Some(source), Some(policy)) = (&project_source, &mut contextual_policy) {
        if let Err(error) = run_db_blocking(|| {
            cairn_core_base::config_disables::apply_contextual_disables(
                &orch.db.local,
                &source.project_id,
                policy,
            )
        }) {
            contextual_policy = None;
            config_diagnostic = Some(format!("Cairn could not read project disables. Contextual packages are unavailable: {error}"));
        }
    }

    let read_only = run_db_blocking(|| crate::execution::jobs::run_is_read_only(orch, run_id))?;
    let mcp_reach = run_db_blocking(|| crate::authorization::fence::mcp_reach(orch, Some(run_id)))
        .unwrap_or_else(|error| {
            log::warn!("The prompt for run {run_id} lists every MCP server: {error}");
            cairn_domain::AgentReach::WIDEST
        });
    let (available_agents, prompt_profile) = {
        use crate::config::contextual_packages::ContextualPackageKind;
        use crate::config::{agents as config_agents, ConfigResult};
        let mut by_id = std::collections::BTreeMap::new();
        for result in config_agents::list_agents(&session_library).unwrap_or_default() {
            if let ConfigResult::Ok(agent) = result {
                by_id.entry(agent.id.clone()).or_insert(agent);
            }
        }
        by_id.retain(|id, agent| {
            agent.classification() != cairn_domain::AgentClassification::System
                && contextual_policy.as_ref().is_some_and(|policy| {
                    policy.is_selected(ContextualPackageKind::Agent, id, &agent.bundles)
                })
        });
        let mut available: Vec<_> = by_id
            .into_values()
            .map(|agent| (agent.name, agent.description))
            .collect();
        available.sort_by(|a, b| a.0.cmp(&b.0));
        (
            available,
            crate::system_prompt::PromptProfile::for_agent(read_only),
        )
    };

    Ok(LaunchLibrary {
        project_settings,
        config_diagnostic,
        external_mcp_refused,
        mcp_reach,
        roots: session_library,
        contextual_policy,
        available_agents,
        prompt_profile,
    })
}

fn role_prompt_head(
    orch: &Orchestrator,
    run_id: &str,
    db_context: &SessionDbContext,
    library: &LaunchLibrary,
    agent_config: Option<&crate::models::AgentConfig>,
    output_schema: Option<&crate::models::OutputSchemaInfo>,
    execution_id: Option<&str>,
) -> Result<String, String> {
    use cairn_config::skills as config_skills;
    let authoring = library.authoring();
    let prompt_pins = db_context
        .job_id
        .clone()
        .map(|job_id| crate::execution::jobs::load_job_prompt_pins(orch, job_id))
        .transpose()?
        .unwrap_or_default();
    let pinned_ids: std::collections::HashSet<&str> = prompt_pins
        .skills
        .iter()
        .map(|(pin, _)| pin.name.as_str())
        .collect();
    let skill_catalog = library
        .contextual_policy
        .as_ref()
        .and_then(|policy| config_skills::contextual_skill_groups(&library.roots, policy).ok())
        .map(|groups| render_skill_catalog(&groups, &pinned_ids))
        .unwrap_or_default();

    let mut content = agent_config.map(|a| a.prompt.clone()).unwrap_or_default();

    content =
        declarative_owner_base(&content, prompt_pins.neutral_owner_body.as_deref()).to_owned();
    for (pin, package) in &prompt_pins.skills {
        let body = config_skills::pinned_skill_prompt(pin, package)?;
        content.push_str(&format!("\n\n## Attached skill: {}\n\n{body}", pin.name));
    }

    let instruction = match (db_context.recipe_node_id.as_deref(), execution_id) {
        (Some(node_id), Some(execution_id)) => {
            resolve_instruction_prompt(orch, execution_id, node_id)
        }
        _ => String::new(),
    };
    if !instruction.is_empty() {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str(&instruction);
    }

    if let Some(notice) = library.roots.project_boot_notice() {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str("## Project Library\n\n");
        content.push_str(&notice);
    }

    if let Some(diagnostic) = &library.config_diagnostic {
        content.push_str("\n\n## Project Configuration\n\n");
        content.push_str(diagnostic);
    }

    if !library.available_agents.is_empty() {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str("## Available Agents\n\n");
        content.push_str(
                    "Spawn these agents by appending to your node's tasks collection (`cairn:~/tasks`) via `write`, using the agent name as `subagentType`:\n\n",
                );
        for (name, description) in &library.available_agents {
            content.push_str(&format!("- **{}**: {}\n", name, description));
        }
    }

    if !skill_catalog.is_empty() {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str(&skill_catalog);
    }

    if !db_context.available_threads.is_empty() {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str("## Project Threads\n\n");
        let project_key = db_context.project_key.as_deref().unwrap_or("PROJECT");
        content.push_str(&format!(
                    "Read the full collection at cairn://p/{project_key}/threads. Threads in this project:\n\n"
                ));
        let mut children = false;
        for (home, jurisdiction) in &db_context.available_threads {
            let (indent, charter) = if home.is_child() {
                children = true;
                (
                    "  ",
                    jurisdiction.as_deref().map(|value| {
                        let flat = value.split_whitespace().collect::<Vec<_>>().join(" ");
                        if flat.chars().count() > 160 {
                            format!("{}…", flat.chars().take(159).collect::<String>())
                        } else {
                            flat
                        }
                    }),
                )
            } else {
                ("", jurisdiction.clone())
            };
            content.push_str(&format!(
                "{indent}- {}{}\n",
                cairn_uri::build_thread_uri(project_key, home),
                charter
                    .map(|value| format!(" — {value}"))
                    .unwrap_or_default()
            ));
        }
        if children {
            content.push_str(
                        "\nAn indented thread is a child of the thread above it and reports to it. Route to the parent unless the child's charter names the thing exactly.\n",
                    );
        }
    }

    if db_context.is_root_thread_session() {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str(cairn_core_base::threads::reporting::root_section());
    }

    if let Some(section) = db_context
        .project_key
        .as_deref()
        .and_then(|key| build_project_roots_section(key, &db_context.project_roots))
    {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str(&section);
    }

    // WHY: only locally configured server identity belongs in the trusted
    // prompt; remote tool metadata is discovered through MCP resource
    // reads, never through the catalog store during prompt assembly.
    let reaches_every = library.mcp_reach.mcp_servers.is_every();
    let mcp_servers = if library.external_mcp_refused && reaches_every {
        Default::default()
    } else {
        crate::config::mcp_servers::prompt_mcp_servers(
            &library.mcp_reach,
            &orch.config_dir,
            library
                .project_settings
                .as_ref()
                .filter(|_| reaches_every)
                .and_then(|settings| settings.mcp_servers.as_ref()),
            &crate::config::machine_services::MachineServiceSnapshot::capture(orch),
        )
    };
    if let Some(section) = crate::config::mcp_servers::render_mcp_affordance_block(&mcp_servers) {
        if !content.is_empty() {
            content.push_str("\n\n");
        }
        content.push_str(&section);
    }

    if let Some(proj_config) = &library.project_settings {
        if let Some(checks) = proj_config.checks.as_ref().filter(|_| authoring) {
            let section = build_project_checks_section(checks);
            if let Some(section) = section {
                if !content.is_empty() {
                    content.push_str("\n\n");
                }
                content.push_str(&section);
            }
        }
    }

    if db_context.project_id.is_some() {
        let standing = {
            let (orch, run_id) = (orch.clone(), run_id.to_string());
            cairn_core_base::storage::run_db_blocking(move || async move {
                Ok(crate::standing_grants::launch_section(&orch, &run_id).await)
            })
            .ok()
            .flatten()
        };
        if let Some(section) = standing {
            if !content.is_empty() {
                content.push_str("\n\n");
            }
            content.push_str(&section);
        }
    }

    if let Some(proj_config) = &library.project_settings {
        if let Some(terminal_commands) =
            proj_config.terminal_commands.as_ref().filter(|_| authoring)
        {
            if let Some(section) = build_available_terminals_section(terminal_commands) {
                if !content.is_empty() {
                    content.push_str("\n\n");
                }
                content.push_str(&section);
            }
        }

        if let Some(ref references) = proj_config.references {
            if !references.is_empty() {
                let references_section =
                    crate::references::build_references_prompt(&orch.config_dir, references);
                if !references_section.is_empty() {
                    if !content.is_empty() {
                        content.push_str("\n\n");
                    }
                    content.push_str(&references_section);
                }
            }
        }
    }

    if let Some(sections) = &prompt_pins.owner_sections {
        if !sections.is_empty() {
            if !content.is_empty() {
                content.push_str("\n\n");
            }
            content.push_str(sections);
        }
    } else {
        if let Some(info) = output_schema {
            if let Ok(schema_value) = crate::output_schemas::resolve_output_schema(
                orch.schema_dir.as_deref(),
                &info.schema,
            ) {
                let delivery = match (db_context.recipe_node_id.as_deref(), execution_id) {
                    (Some(node_id), Some(execution_id)) => {
                        resolve_is_delivery(orch, execution_id, node_id)
                    }
                    _ => false,
                };
                let section = build_output_artifact_section(info, &schema_value, delivery);
                if !content.is_empty() {
                    content.push_str("\n\n");
                }
                content.push_str(&section);
            }
        }

        if output_schema.is_none() {
            if let (Some(node_id), Some(execution_id)) =
                (db_context.recipe_node_id.as_deref(), execution_id)
            {
                if resolve_is_long_running(orch, execution_id, node_id, false) {
                    if !content.is_empty() {
                        content.push_str("\n\n");
                    }
                    content.push_str(&build_standing_node_section());
                }
            }
        }
    }

    if let (Some(node_id), Some(execution_id)) =
        (db_context.recipe_node_id.as_deref(), execution_id)
    {
        if let Some(section) = resolve_contribution_section(orch, execution_id, node_id) {
            if !content.is_empty() {
                content.push_str("\n\n");
            }
            content.push_str(&section);
        }
    }

    if let (None, Some(node_id), Some(execution_id)) = (
        &prompt_pins.owner_sections,
        db_context.recipe_node_id.as_deref(),
        execution_id,
    ) {
        let ctx_self_targets = resolve_ctx_self_targets(orch, execution_id, node_id);
        if let Some(section) = build_ctx_self_section(&ctx_self_targets, orch.schema_dir.as_deref())
        {
            if !content.is_empty() {
                content.push_str("\n\n");
            }
            content.push_str(&section);
        }
    }

    Ok(content)
}

const ROLE_OPEN: &str = "<agent_role>\n";
const ROLE_CLOSE: &str = "\n</agent_role>";

#[doc(hidden)]
pub struct CurrentPrompt {
    #[doc(hidden)]
    pub segments: Vec<PromptSegment>,
    #[doc(hidden)]
    pub project_unread: bool,
}

impl CurrentPrompt {
    #[doc(hidden)]
    pub fn stable_part_differs(&self, opening: &[PromptSegment]) -> bool {
        self.stable_text(&self.segments) != self.stable_text(opening)
    }

    // WHY: a machine-served MCP server is listed only while a machine serving it is
    // connected, so its entry comes and goes with no change to the instructions.
    fn stable_text(&self, segments: &[PromptSegment]) -> String {
        segments
            .iter()
            .filter(|segment| segment.kind != SEGMENT_KIND_DYNAMIC)
            .filter(|segment| !(self.project_unread && segment.kind == SEGMENT_KIND_PROJECT))
            .map(|segment| crate::config::mcp_servers::without_machine_services(&segment.text))
            .collect()
    }
}

#[doc(hidden)]
pub fn current_prompt(
    orch: &Orchestrator,
    run_id: &str,
    agent_config: Option<&crate::models::AgentConfig>,
    output_schema: Option<&crate::models::OutputSchemaInfo>,
    execution_id: Option<&str>,
) -> Result<CurrentPrompt, String> {
    let db_context = session_db_context(orch, run_id)?;
    let library = load_launch_library(orch, db_context.project_id.as_deref(), run_id)?;
    let head = role_prompt_head(
        orch,
        run_id,
        &db_context,
        &library,
        agent_config,
        output_schema,
        execution_id,
    )?;
    let (project, project_unread) = match run_db_blocking(|| {
        crate::workspace::instructions::read_project_instructions(orch, run_id)
    }) {
        Ok(found) => (found.map(|found| found.text), false),
        Err(error) => {
            log::warn!(
                "Comparing the prompt of run {run_id} without project instructions: {error}"
            );
            (None, true)
        }
    };
    let preferences = run_db_blocking(|| {
        crate::workspace::instructions::read_project_preferences(
            orch,
            db_context.project_id.as_deref(),
        )
    })?;
    Ok(CurrentPrompt {
        segments: assemble_prompt_segments(
            &crate::system_prompt::cairn_system_prompt(library.prompt_profile),
            crate::workspace::instructions::read_workspace_instructions().as_deref(),
            preferences.as_deref(),
            project.as_deref(),
            Some(&format!("{ROLE_OPEN}{head}{ROLE_CLOSE}")),
            Some(ROLE_CLOSE),
        ),
        project_unread,
    })
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn start_agent_session(
    orch: &Orchestrator,
    run_id: &str,
    prompt: &str,
    session_start: SessionStart,
    model: Option<Model>,
    prepared_turn: Option<crate::backends::PreparedTurnReceiver>,
    agent_config: Option<&crate::models::AgentConfig>,
    _output_schema: Option<&crate::models::OutputSchemaInfo>,
    constrain_output_natively: bool,
    _is_job_level: bool,
    _execution_id: Option<&str>,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    opening_author: cairn_models::interface::session::InputAuthor,
    prepared_launch_branch: Option<&cairn_core_base::storage::PreparedLaunchBranch>,
    credential_access: crate::credentials::CredentialAccess,
    login_account: Option<String>,
) -> Result<(), String> {
    orch.provider_metadata()?;
    log::debug!("start_agent_session: entered");
    let start_time = std::time::Instant::now();
    let session_id_for_timing = session_start.session_id().to_string();
    let mut event = crate::resume_timing::ResumeTimingEvent::new("session_prepare_start");
    event.run_id = Some(run_id);
    event.session_id = Some(&session_id_for_timing);
    event.bytes = Some(prompt.len());
    event.emit();

    log::debug!("start_agent_session: ensuring MCP config");

    let db_context = session_db_context(orch, run_id)?;
    if let Some(error) = db_context
        .project_id
        .as_deref()
        .and_then(|id| orch.startup_readiness.workspace_store_failure(id))
    {
        return Err(error.to_string());
    }
    let mut event = crate::resume_timing::ResumeTimingEvent::new("session_db_context_ready")
        .elapsed(start_time);
    event.run_id = Some(run_id);
    event.session_id = Some(&session_id_for_timing);
    event.emit();
    let home_uri = db_context.home_uri.clone();
    let session_project_id = db_context.project_id.clone();
    let process_residence = db_context
        .job_id
        .as_deref()
        .map(|job_id| crate::scratch::ensure_job_scratch_dir(job_id, Some(&home_uri)))
        .ok_or_else(|| format!("Run {run_id} has no owning job for process residence"))?;
    let process_residence = process_residence.to_string_lossy().to_string();
    log::info!("Session home URI: {}", home_uri);

    let contextual_ready = std::time::Instant::now();
    let library = load_launch_library(orch, db_context.project_id.as_deref(), run_id)?;
    let prompt_profile = library.prompt_profile;
    let authoring = library.authoring();

    let mut event = crate::resume_timing::ResumeTimingEvent::new("contextual_packages_ready")
        .elapsed(contextual_ready);
    event.run_id = Some(run_id);
    event.session_id = Some(&session_id_for_timing);
    event.count = Some(library.available_agents.len());
    event.emit();

    // WHY: a profile generation's run is marked in the private ledger here, before
    // its first credential exists, because this is the one funnel every agent
    // process passes; a ledger that cannot be written refuses the start.
    let held_at_gate = {
        let issue_ids: Vec<&str> = db_context.run_issue_id.iter().map(String::as_str).collect();
        run_db_blocking(|| {
            orch.inference().mark_run(
                &orch.db.local,
                run_id,
                db_context.job_id.as_deref(),
                &issue_ids,
            )
        })
        .map_err(|error| format!("run {run_id}: generation scope marker: {error}"))?
        .is_some()
    };
    // WHY: the MCP config is built per run and passed inline, never a shared
    // file, so concurrent sessions cannot clobber each other's `CAIRN_HOME_URI`.
    let mcp = crate::config::mcp_setup::runner_stdio_attachment(orch, Some(home_uri.as_str()));
    let mcp_bearer = Some(crate::callback::run_bearer::bearer_for_attachment(
        orch, &mcp, run_id, &home_uri,
    )?);
    log::debug!("start_agent_session: MCP attachment built inline");
    let mut event =
        crate::resume_timing::ResumeTimingEvent::new("mcp_config_ready").elapsed(start_time);
    event.run_id = Some(run_id);
    event.session_id = Some(&session_id_for_timing);
    event.emit();

    let workspace_settings = crate::config::settings::load_settings(&orch.config_dir);

    let agent_config = agent_config.cloned();

    let (
        effective_model,
        final_prompt,
        system_prompt_content,
        system_prompt_dynamic_tail,
        backend,
        spawning_backend,
        permissions,
        max_thinking_tokens,
        reasoning_effort,
        service_tier,
    ) = {
        let run_issue_id = db_context.run_issue_id.clone();
        let project_key = db_context.project_key.clone();
        let project_path_for_prompt = db_context.project_path.clone();

        // WHY: runtime extras come from the AgentConfig resolved at launch or edit,
        // never from current presets, so a resumed session stays stable across
        // workspace-settings changes.
        let (max_thinking_tokens, reasoning_effort, service_tier) = {
            let extras = agent_config
                .as_ref()
                .and_then(|ac| ac.extras.clone())
                .unwrap_or_default();
            (
                extras
                    .max_thinking_tokens
                    .or(workspace_settings.max_thinking_tokens),
                extras.reasoning_effort.clone(),
                extras.service_tier.clone(),
            )
        };

        let resolved_model = model.clone();

        let effective_backend_name = backends::effective_backend_name(
            agent_config.as_ref().and_then(|ac| ac.selection.as_ref()),
            resolved_model.as_ref().map(Model::as_str),
        );

        let spawning_backend = effective_backend_name
            .as_deref()
            .unwrap_or(backends::CLAUDE_FAMILY_BACKEND);
        backends::agy::refuse_off_provider(
            spawning_backend,
            resolved_model.as_ref().map(Model::as_str),
        )?;
        let recorded_backend = run_db_blocking({
            let dbs = orch.db.clone();
            let run_id = run_id.to_string();
            let session_id = session_id_for_timing.clone();
            move || async move {
                let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                    .await
                    .map_err(|error| error.to_string())?;
                crate::sessions::queries::get(db.as_ref(), &session_id)
                    .await
                    .map(|session| session.backend)
            }
        })?;
        if !recorded_backend.eq_ignore_ascii_case(spawning_backend) {
            return Err(format!(
                "refusing to start session {} on {} because its authoritative backend is {}",
                session_id_for_timing, spawning_backend, recorded_backend
            ));
        }

        let backend = backend_for_session(orch, effective_backend_name.as_deref());

        let permissions = backends::AgentPermissions::new(
            agent_config
                .as_ref()
                .and_then(|ac| ac.fence)
                .unwrap_or_default(),
        );

        let (system_prompt_content, system_prompt_dynamic_tail) = {
            let mut content = role_prompt_head(
                orch,
                run_id,
                &db_context,
                &library,
                agent_config.as_ref(),
                _output_schema,
                _execution_id,
            )?;
            let dynamic_start = content.len();
            if !content.is_empty() {
                content.push_str("\n\n");
            }
            let scratch_dir = db_context.job_id.as_deref().map(|jid| {
                crate::scratch::ensure_job_scratch_dir(jid, Some(&db_context.home_uri))
                    .to_string_lossy()
                    .to_string()
            });
            let placement_default = db_context
                .job_id
                .as_deref()
                .and_then(|job_id| resolve_placement_default_line(orch, run_id, job_id));
            let compile_advisory = authoring
                .then(|| {
                    resolve_compile_advisory_line(orch, run_id, &db_context, prepared_launch_branch)
                })
                .flatten();
            let merge_authority = db_context
                .project_id
                .as_deref()
                .and_then(|project_id| resolve_merge_authority_line(orch, project_id));
            let attached_buckets = resolve_attached_buckets_section(orch, run_id);
            content.push_str(&build_orientation_block(
                &home_uri,
                project_key.as_deref(),
                project_path_for_prompt.as_ref().and_then(|p| p.to_str()),
                db_context.effective_base_branch.as_deref(),
                scratch_dir.as_deref(),
                resolved_model.as_ref().map(|m| m.as_str()),
                placement_default.as_deref(),
                compile_advisory.as_deref(),
                merge_authority.as_deref(),
            ));
            let linear_sessions = resolve_linear_sessions_section(orch, run_id);
            for section in [attached_buckets, linear_sessions].into_iter().flatten() {
                content.push_str("\n\n");
                content.push_str(&section);
            }

            let dynamic_tail = format!("{}{ROLE_CLOSE}", &content[dynamic_start..]);
            let wrapped = format!("{ROLE_OPEN}{content}{ROLE_CLOSE}");
            (Some(wrapped), Some(dynamic_tail))
        };

        // WHY: messaging catch-up rides the user message, not the cached system
        // prompt, so the system-prompt prefix stays byte-identical across resumes
        // and the provider reuses its prompt cache.
        let messaging_section = build_messaging_context(
            orch,
            project_key.as_deref().unwrap_or(""),
            run_issue_id.as_deref(),
            run_id,
        );
        let resolved_prompt = compose_user_message(prompt, &messaging_section);

        (
            resolved_model,
            resolved_prompt,
            system_prompt_content,
            system_prompt_dynamic_tail,
            backend,
            spawning_backend.to_string(),
            permissions,
            max_thinking_tokens,
            reasoning_effort,
            service_tier,
        )
    };

    let routed_provider = crate::credentials::RoutedProvider::for_backend(&spawning_backend);
    let requested_model = effective_model.as_ref().map(|model| model.as_str());
    let resolved_identity = if let Some(identity) = identity_override {
        Some(identity)
    } else if let (
        Some(crate::credentials::RoutedProvider::Agy),
        SessionStart::Fork {
            session_id,
            source_backend_id,
        },
    ) = (routed_provider, &session_start)
    {
        resolve_agy_fork_identity(
            orch,
            session_id,
            source_backend_id,
            session_project_id.as_deref(),
            requested_model,
        )?
    } else if let Some(provider) = routed_provider {
        let session_id = session_start.session_id().to_string();
        resolve_routed_session_identity(
            orch,
            provider,
            &session_id,
            session_project_id.as_deref(),
            requested_model,
            snapshot_account_override(orch, run_id)?.as_deref(),
        )?
    } else {
        let project_overrides = session_project_id.as_ref().and_then(|pid| {
            orch.provider_metadata()
                .ok()
                .flatten()
                .and_then(|store| store.project_overrides.get(pid).cloned())
        });
        orch.resolve_identity_for_project(session_project_id.as_deref(), project_overrides.as_ref())
    };
    let resolved_account_id = if routed_provider.is_some() {
        let session_id = session_start.session_id().to_string();
        cairn_core_base::storage::run_db_blocking({
            let db = orch.db.local.clone();
            move || async move { crate::sessions::queries::get(&db, &session_id).await }
        })?
        .account_id
    } else {
        None
    };
    if let (
        Some(provider @ crate::credentials::RoutedProvider::Agy),
        None,
        SessionStart::New { .. },
    ) = (
        routed_provider,
        resolved_account_id.as_deref(),
        &session_start,
    ) {
        return Err(no_credential_cure(provider).to_string());
    }
    if let (Some(provider), Some(account_id)) = (routed_provider, resolved_account_id.as_deref()) {
        match account_selection_diagnostic(
            orch,
            provider,
            run_id,
            &session_id_for_timing,
            session_project_id.as_deref(),
            account_id,
            requested_model,
        ) {
            Ok(diagnostic) => log::info!(
                target: ACCOUNT_SELECTION_LOG_TARGET,
                "{ACCOUNT_SELECTION_LOG_PREFIX}{diagnostic}"
            ),
            Err(error) => log::warn!(
                target: ACCOUNT_SELECTION_LOG_TARGET,
                "Provider account {account_id} pinned for run {run_id} session {session_id_for_timing}; its selection diagnostic is unavailable: {error}"
            ),
        }
    }

    let native_output_schema = if constrain_output_natively {
        _output_schema.and_then(|info| {
            crate::output_schemas::resolve_output_schema(orch.schema_dir.as_deref(), &info.schema)
                .ok()
        })
    } else {
        None
    };

    let project_id = db_context
        .project_id
        .clone()
        .ok_or_else(|| format!("Run {run_id} has no project authority"))?;
    let project_key = db_context
        .project_key
        .clone()
        .ok_or_else(|| format!("Run {run_id} has no project key authority"))?;
    let stable_images_started = std::time::Instant::now();
    let message_text = final_prompt.clone();
    let resolve_project_id = project_id.clone();
    let resolve_project_key = project_key.clone();
    let resolved = cairn_core_base::storage::run_db_blocking(move || async move {
        crate::agent_process::stdin::resolve_stable_images(
            &orch.db,
            &resolve_project_id,
            &resolve_project_key,
            message_text,
        )
        .await
    })?;
    if let Some(diagnostic) = &library.config_diagnostic {
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch,
            run_id,
            Some(&session_id_for_timing),
            None,
            diagnostic,
            serde_json::json!({"subtype": "project_config_unavailable"}),
        ) {
            log::warn!(
                "Failed to record project configuration diagnostic for run {run_id}: {error}"
            );
        }
    }
    resolved.record_note(orch, run_id, Some(&session_id_for_timing), None);
    let message_content = resolved.content;
    let mut event = crate::resume_timing::ResumeTimingEvent::new("stable_images_resolved")
        .elapsed(stable_images_started);
    event.run_id = Some(run_id);
    event.session_id = Some(&session_id_for_timing);
    event.bytes = Some(
        message_content.text.len()
            + message_content
                .images
                .iter()
                .map(|image| image.bytes.len())
                .sum::<usize>(),
    );
    event.emit();

    let session_config = SessionConfig {
        run_id: run_id.to_string(),
        prepared_turn,
        working_dir: process_residence,
        project_id,
        project_key,
        message_content,
        opening_author,
        prompt: final_prompt,
        goal_objective: (!constrain_output_natively)
            .then(|| db_context.goal_objective.clone())
            .flatten(),
        clear_native_goal: !constrain_output_natively && db_context.clear_native_goal,
        system_prompt_content,
        system_prompt_dynamic_tail,
        project_preferences: crate::workspace::instructions::project_preferences_for_launch(
            orch,
            run_id,
            db_context.project_id.as_deref(),
        ),
        project_instructions: crate::workspace::instructions::project_instructions_for_launch(
            orch, run_id,
        ),
        model: effective_model,
        session_start,
        mcp,
        mcp_bearer,
        home_uri: home_uri.clone(),
        max_thinking_tokens,
        reasoning_effort,
        service_tier,
        permissions,
        bidirectional: true,
        identity: resolved_identity,
        account_id: resolved_account_id,
        output_schema: native_output_schema,
        prompt_profile,
        is_ephemeral_call: constrain_output_natively,
        held_at_gate,
        credential_access,
        login_account,
    };

    let mut event =
        crate::resume_timing::ResumeTimingEvent::new("backend_handoff").elapsed(start_time);
    event.run_id = Some(run_id);
    event.session_id = Some(&session_id_for_timing);
    event.bytes = Some(session_config.prompt.len());
    event.emit();
    backends::launch::start_session(orch, &spawning_backend, backend.as_ref(), session_config)
}
