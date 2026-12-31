use super::{run_db, start_ordinary_session, PreparedJob};
use crate::models::{AgentConfig, Model, OutputSchemaInfo, TurnStartReason};
use crate::orchestrator::attention_push::TurnDelivery;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use std::sync::Arc;

use super::private_lane::WORKSPACE;

#[doc(hidden)]
pub mod host_offline;
pub(super) use host_offline::launch_owed_successors;

#[doc(hidden)]
pub const OWNER: &str = "ordinary-session-promoter";

#[doc(hidden)]
pub fn private_lease_owner(orch: &Orchestrator) -> String {
    format!("{OWNER}@{}", orch.boot_at)
}
const PRIVATE_LEASE_SECONDS: i64 = 300;

#[doc(hidden)]
pub fn apply_prepared_identity_metadata(
    identity: &mut cairn_core_base::identity::RuntimeIdentity,
    metadata: cairn_core_base::storage::PreparedUserIdentity,
) {
    identity.user_id = metadata.user_id;
    identity.email = metadata.email;
    identity.name = metadata.name;
}

#[doc(hidden)]
pub enum OrdinaryLease {
    Private(cairn_core_base::storage::AdmissionRequest),
}

struct OrdinaryLaunchState {
    run_status: String,
    turn_awaits_launch: bool,
    project_id: String,
    session_status: String,
    current_session_id: Option<String>,
    turn_run_id: Option<String>,
    correction: CorrectionOwnership,
}

use cairn_db::storage::message_replacements::CorrectionOwnership;

#[doc(hidden)]
pub const STALE_CORRECTION_REFUSAL: &str =
    "prepared correction is no longer the job's current history";
pub const BLOCKED_CORRECTION_REFUSAL: &str = "an edit is reserved on this job";

impl OrdinaryLaunchState {
    fn refusal_reason(&self, session_id: &str, run_id: &str) -> Option<&'static str> {
        if self.session_status != "open" || self.current_session_id.as_deref() != Some(session_id) {
            return Some("session closed before launch");
        }
        if self.run_status != "starting" || !self.turn_awaits_launch {
            return Some("run or turn is no longer launchable");
        }
        match self.correction {
            CorrectionOwnership::NotCorrection => None,
            CorrectionOwnership::Stale => Some(STALE_CORRECTION_REFUSAL),
            CorrectionOwnership::Blocked => Some(BLOCKED_CORRECTION_REFUSAL),
            CorrectionOwnership::Current if self.turn_run_id.as_deref() != Some(run_id) => {
                Some("run or turn is no longer launchable")
            }
            CorrectionOwnership::Current => None,
        }
    }
}

fn load_ordinary_launch_state(
    db: Arc<cairn_core_base::storage::LocalDb>,
    run_id: &str,
    turn_id: &str,
) -> Result<Option<OrdinaryLaunchState>, String> {
    let run = run_id.to_string();
    let turn = turn_id.to_string();
    run_db(async move {
        db.read(|conn| {
            let (run, turn) = (run.clone(), turn.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        format!(
                            "SELECT r.status,{},j.project_id,s.status,j.current_session_id,t.run_id FROM runs r JOIN jobs j ON j.id=r.job_id JOIN sessions s ON s.id=r.session_id JOIN turns t ON t.id=?2 WHERE r.id=?1",
                            super::TURN_AWAITS_LAUNCH_SQL
                        ),
                        (run.as_str(), turn.as_str()),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let (run_status, turn_awaits_launch, project_id, session_status) =
                    (row.text(0)?, row.i64(1)? != 0, row.text(2)?, row.text(3)?);
                let (current_session_id, turn_run_id) = (row.opt_text(4)?, row.opt_text(5)?);
                drop(rows);
                let correction =
                    cairn_db::storage::message_replacements::correction_ownership_conn(conn, &turn)
                        .await?;
                Ok(Some(OrdinaryLaunchState {
                    run_status,
                    turn_awaits_launch,
                    project_id,
                    session_status,
                    current_session_id,
                    turn_run_id,
                    correction,
                }))
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

fn claim_launch<T: Send>(
    orch: &Orchestrator,
    snapshot: &cairn_core_base::storage::PreparedOrdinaryLaunch,
    claim: impl FnOnce() -> Result<T, String> + Send,
) -> Result<Option<T>, String> {
    if snapshot.execution_id.is_empty() {
        return claim().map(Some);
    }
    if snapshot.origin.is_urgent() {
        return crate::execution::queue::claim_unless_batched(orch, &snapshot.execution_id, claim);
    }
    crate::execution::queue::claim_under_queue(
        orch,
        &snapshot.execution_id,
        &snapshot.job_id,
        &snapshot.turn_id,
        snapshot.provider_account_id.as_deref(),
        claim,
    )
}

fn resume_warm_race(
    orch: &Orchestrator,
    lease: &OrdinaryLease,
    snapshot: &cairn_core_base::storage::PreparedOrdinaryLaunch,
    warm_run_id: &str,
    launch_guard: std::sync::MutexGuard<'_, ()>,
) -> Result<bool, String> {
    let owning = run_db({
        let dbs = orch.db.clone();
        let run_id = snapshot.run_id.clone();
        async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let state = load_ordinary_launch_state(owning.clone(), &snapshot.run_id, &snapshot.turn_id)?
        .ok_or_else(|| "prepared ordinary warm continuation is no longer durable".to_string())?;
    if let Some(reason) = state.refusal_reason(&snapshot.session_id, &snapshot.run_id) {
        return withdraw_unlaunched(orch, lease, snapshot, launch_guard, reason);
    }
    let project_id = state.project_id;

    let deliver = || {
        finish(
            orch,
            lease,
            "cancelled",
            Some("warm process won queued cold launch race"),
        )?;
        Ok(super::lifecycle::deliver_prepared_warm_continuation(
            orch,
            &owning,
            warm_run_id,
            snapshot,
            &project_id,
        ))
    };
    let Some(delivered) = claim_launch(orch, snapshot, deliver)? else {
        transition(orch, lease, "leased", "queued")?;
        drop(launch_guard);
        return Ok(false);
    };
    let db = owning.clone();
    let cold_run_id = snapshot.run_id.clone();
    run_db(async move {
        db.write(move |conn| {
            let cold_run_id = cold_run_id.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                conn.execute(
                    "UPDATE runs SET status='exited',exit_reason='warm_race_reused',exited_at=?2,updated_at=?2 WHERE id=?1 AND status='starting'",
                    (cold_run_id.clone(), now),
                )
                .await?;
                cairn_core_base::storage::withdraw_queued_ordinary_admission(
                    conn,
                    &cold_run_id,
                    "warm process won queued cold launch race",
                    now,
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| e.to_string())
    })?;
    orch.db.local.provider_admission_changed();
    if let Err(error) = delivered {
        drop(launch_guard);
        cairn_core_base::storage::run_db_blocking(|| async {
            crate::runs::durable_suspend::announce_failed_resume(orch, &owning, &snapshot.job_id)
                .await;
            Ok::<_, String>(())
        })?;
        return Err(error);
    }
    Ok(false)
}

fn withdraw_behind_unconfirmed_turn(
    orch: &Orchestrator,
    lease: &OrdinaryLease,
    snapshot: &cairn_core_base::storage::PreparedOrdinaryLaunch,
    launch_guard: std::sync::MutexGuard<'_, ()>,
    reason: &str,
) -> Result<bool, String> {
    let owning = run_db({
        let dbs = orch.db.clone();
        let run_id = snapshot.run_id.clone();
        async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    super::lifecycle::results_to_keep(
        orch,
        &owning,
        &snapshot.turn_id,
        reason,
        crate::runs::durable_suspend::LostInput::Deferred,
    )
    .keep(&owning)?;
    withdraw_unlaunched(orch, lease, snapshot, launch_guard, reason)
}

impl OrdinaryLease {
    fn request_id(&self) -> &str {
        match self {
            Self::Private(v) => &v.request_id,
        }
    }
    fn launch_key(&self) -> &str {
        match self {
            Self::Private(v) => &v.launch_key,
        }
    }
    fn generation(&self) -> i64 {
        match self {
            Self::Private(v) => v.lease_generation,
        }
    }
    fn workspace_key(&self) -> String {
        WORKSPACE.into()
    }
    fn owner(&self) -> Result<String, String> {
        match self {
            Self::Private(request) => request
                .lease_owner
                .clone()
                .ok_or_else(|| "private ordinary lease has no owner".into()),
        }
    }
}

fn prepared_credential_access(prompt_allowed: bool) -> crate::credentials::CredentialAccess {
    if prompt_allowed {
        crate::credentials::CredentialAccess::PromptAllowed
    } else {
        crate::credentials::CredentialAccess::NoPrompt
    }
}

fn backend_for(prepared: &PreparedJob) -> std::sync::Arc<dyn crate::backends::AgentBackend> {
    crate::backends::backend_for_name(Some(&backend_key_for(prepared))).into()
}

pub(super) fn backend_key_for(prepared: &PreparedJob) -> String {
    crate::backends::effective_backend_name(
        prepared
            .agent_config
            .as_ref()
            .and_then(|config| config.selection.as_ref()),
        prepared.job_model.as_ref().map(Model::as_str),
    )
    .unwrap_or_else(|| crate::backends::CLAUDE_FAMILY_BACKEND.to_string())
}

#[doc(hidden)]
pub async fn recover_on_startup(orch: &Orchestrator) {
    let now = chrono::Utc::now().timestamp();
    let current_owner = private_lease_owner(orch);
    if let Err(error) = cairn_core_base::storage::requeue_orphaned_admissions(
        &orch.db.local,
        WORKSPACE,
        Some(&current_owner),
        now,
    )
    .await
    {
        log::warn!("ordinary admission recovery could not reclaim leases: {error}");
    }
    let recovered_orch = orch.clone();
    if let Err(error) = tokio::task::spawn_blocking(move || {
        super::private_lane::withdraw_orphaned_ordinary_admissions(&recovered_orch);
        super::private_lane::promote_private_lanes_blocking(&recovered_orch);
    })
    .await
    {
        log::warn!("ordinary admission recovery worker failed: {error}");
    }
}

fn hold_unserved_launch(
    orch: &Orchestrator,
    launch: OrdinaryLaunchRef<'_>,
    refusal: &cairn_models::types::supply::CapacityRefusal,
) -> Result<String, String> {
    let OrdinaryLaunchRef {
        job_id,
        run_id,
        turn_id,
        start_reason,
        resume_json,
        login_account,
        ..
    } = launch;
    let owning = owning_db_for_job(orch, job_id)?;
    let waits_for_sign_ins =
        cairn_attention::wakes::provider_limits::sign_in_wait_model_ref(&refusal.subject).is_some();
    // WHY: a launch its own hold released is handed back to that hold, whose history backs it off;
    // a second hold here would start that history again.
    if waits_for_sign_ins {
        use cairn_attention::wakes::provider_limits::{
            rest_claim_on_sign_ins, ClaimReturn, RefusedLaunch, SIGN_INS_UNAVAILABLE_SUPERSEDED,
            SIGN_INS_UNAVAILABLE_UNHELD,
        };
        match super::run_db_borrowed(rest_claim_on_sign_ins(
            &owning,
            std::sync::Arc::new(crate::attention_host::CoreRecipients),
            job_id,
            RefusedLaunch { run_id, turn_id },
            refusal,
            login_account,
            chrono::Utc::now().timestamp(),
        ))? {
            Some(ClaimReturn::Restored) => return Ok(refusal.reason.clone()),
            Some(ClaimReturn::Superseded) => {
                log::info!("job {job_id}'s refused launch was replaced by newer work");
                return Ok(SIGN_INS_UNAVAILABLE_SUPERSEDED.to_string());
            }
            Some(ClaimReturn::NotRestored(why)) => {
                log::error!(
                    "job {job_id}'s launch could not read its sign-in, and the hold that released it could not be restored: {why}"
                );
                return Ok(SIGN_INS_UNAVAILABLE_UNHELD.to_string());
            }
            None => {}
        }
    }
    let Some(kind) = held_launch_kind(&owning, job_id, start_reason)? else {
        return Ok(if waits_for_sign_ins {
            cairn_attention::wakes::provider_limits::SIGN_INS_UNAVAILABLE_UNHELD.to_string()
        } else {
            refusal.reason.clone()
        });
    };
    super::hold_unread_launch(
        &owning,
        job_id,
        kind,
        Some(run_id),
        Some(turn_id),
        refusal,
        resume_json,
        login_account,
    )?;
    Ok(refusal.reason.clone())
}

fn hold_unread_login(
    orch: &Orchestrator,
    launch: OrdinaryLaunchRef<'_>,
    backend_name: &str,
    requested_model: Option<&str>,
    refusal: crate::backends::session_login::LoginRefusal,
) -> Result<String, String> {
    let account = refusal.account_id.clone();
    let error = crate::backends::session_login::refused_login(orch, launch.run_id, refusal);
    log::warn!(
        "job {}'s launch waits for its sign-in: {error}",
        launch.job_id
    );
    hold_unserved_launch(
        orch,
        launch.refused_on(account.as_deref()),
        &cairn_attention::wakes::provider_limits::sign_in_wait(backend_name, requested_model),
    )
}

fn owning_db_for_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<std::sync::Arc<cairn_core_base::storage::LocalDb>, String> {
    run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())
        }
    })
}

fn held_launch_kind(
    owning: &std::sync::Arc<cairn_core_base::storage::LocalDb>,
    job_id: &str,
    start_reason: &TurnStartReason,
) -> Result<Option<cairn_attention::wakes::provider_limits::HoldKind>, String> {
    if *start_reason != TurnStartReason::Initial {
        return Ok(Some(
            cairn_attention::wakes::provider_limits::HoldKind::Resume,
        ));
    }
    let db = owning.clone();
    let job_id = job_id.to_string();
    let placed = run_db(async move {
        db.query_opt(
            "SELECT 1 FROM jobs WHERE id = ?1 AND recipe_node_id IS NOT NULL AND execution_id IS NOT NULL",
            (job_id,),
            |_| Ok(()),
        )
        .await
        .map(|row| row.is_some())
        .map_err(|error| error.to_string())
    })?;
    Ok(placed.then_some(cairn_attention::wakes::provider_limits::HoldKind::Launch))
}

#[derive(Clone, Copy)]
struct OrdinaryLaunchRef<'a> {
    job_id: &'a str,
    run_id: &'a str,
    turn_id: &'a str,
    session_id: &'a str,
    start_reason: &'a TurnStartReason,
    resume_json: Option<&'a str>,
    login_account: Option<&'a str>,
}

impl<'a> OrdinaryLaunchRef<'a> {
    fn refused_on(self, account: Option<&'a str>) -> Self {
        Self {
            login_account: account.or(self.login_account),
            ..self
        }
    }
}

impl<'a> From<&'a PreparedJob> for OrdinaryLaunchRef<'a> {
    fn from(prepared: &'a PreparedJob) -> Self {
        Self {
            job_id: &prepared.job_id,
            run_id: &prepared.run_id,
            turn_id: &prepared.turn_id,
            session_id: &prepared.session_id,
            start_reason: &prepared.start_reason,
            resume_json: prepared.resume_json.as_deref(),
            login_account: prepared.login_account.as_deref(),
        }
    }
}

impl<'a> From<&'a cairn_core_base::storage::PreparedOrdinaryLaunch> for OrdinaryLaunchRef<'a> {
    fn from(snapshot: &'a cairn_core_base::storage::PreparedOrdinaryLaunch) -> Self {
        Self {
            job_id: &snapshot.job_id,
            run_id: &snapshot.run_id,
            turn_id: &snapshot.turn_id,
            session_id: &snapshot.session_id,
            start_reason: &snapshot.reason,
            resume_json: snapshot.resume_json.as_deref(),
            login_account: snapshot.login_account_id.as_deref(),
        }
    }
}

// WHY: only a readable account list proves that a person removed the account, so an unreadable list
// keeps the wait on it. A locked or missing secret is not a removal.
fn configured_login_account(orch: &Orchestrator, login_account: Option<String>) -> Option<String> {
    let account_id = login_account?;
    let Ok(metadata) = orch.provider_metadata() else {
        return Some(account_id);
    };
    let configured = metadata.is_some_and(|metadata| {
        metadata
            .accounts
            .iter()
            .any(|account| account.id == account_id)
    });
    if !configured {
        log::info!(
            "provider account {account_id} was removed, so its waiting launch routes afresh"
        );
    }
    configured.then_some(account_id)
}

// WHY: an API-key fallback pins no session, so routing would choose afresh and could move a waiting
// launch to an account it never refused. A pinned login keeps its session's own routing.
fn waited_login_identity(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    project_id: &str,
    login_account: Option<&str>,
) -> Result<Option<cairn_core_base::identity::RuntimeIdentity>, String> {
    use cairn_core_base::identity::CredentialStoreExt;
    let (Some(account_id), Ok(metadata)) = (login_account, orch.provider_metadata()) else {
        return Ok(None);
    };
    let waited = metadata.as_ref().and_then(|store| {
        store
            .accounts_for_provider(provider.api_provider(), Some(project_id))
            .into_iter()
            .find(|account| account.id == account_id)
            .map(|account| (store, provider.routes(&account.auth)))
    });
    match waited {
        None => Err(format!(
            "The {} account this session was waiting for is no longer configured",
            provider.backend()
        )),
        Some((_, true)) => Ok(None),
        Some((store, false)) => Ok(Some(store.resolve_with_routed_account(
            provider,
            Some(project_id),
            account_id,
        ))),
    }
}

fn route_ordinary_launch(
    orch: &Orchestrator,
    provider: crate::credentials::RoutedProvider,
    session_start: &crate::backends::SessionStart,
    launch: OrdinaryLaunchRef<'_>,
    project_id: &str,
    requested_model: Option<&str>,
) -> Result<Option<cairn_core_base::identity::RuntimeIdentity>, String> {
    if let Some(identity) = waited_login_identity(orch, provider, project_id, launch.login_account)?
    {
        return Ok(Some(identity));
    }
    let routed = match (provider, session_start) {
        (
            crate::credentials::RoutedProvider::Agy,
            crate::backends::SessionStart::Fork {
                source_backend_id, ..
            },
        ) => crate::orchestrator::session::resolve_agy_fork_identity(
            orch,
            launch.session_id,
            source_backend_id,
            Some(project_id),
            requested_model,
        ),
        _ => crate::orchestrator::session::resolve_routed_session_identity(
            orch,
            provider,
            launch.session_id,
            Some(project_id),
            requested_model,
            crate::orchestrator::session::snapshot_account_override(orch, launch.run_id)?
                .as_deref(),
        ),
    };
    match routed {
        Ok(identity) => Ok(identity),
        Err(crate::orchestrator::session::RouteRefusal::NoSupply(refusal)) => {
            Err(hold_unserved_launch(orch, launch, &refusal)?)
        }
        Err(refusal) => {
            let reason = String::from(refusal);
            let reported = run_db({
                let dbs = orch.db.clone();
                let job_id = launch.job_id.to_string();
                let reason = reason.clone();
                async move {
                    let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                        .await
                        .map_err(|error| error.to_string())?;
                    let now = chrono::Utc::now().timestamp();
                    db.write(|conn| {
                        let job_id = job_id.clone();
                        let reason = reason.clone();
                        Box::pin(async move {
                            cairn_db::stored_status::notifications::launch_refused(
                                conn, &job_id, &reason, now,
                            )
                            .await
                        })
                    })
                    .await
                    .map_err(|error| error.to_string())
                }
            });
            if let Err(error) = reported {
                log::warn!(
                    "could not tell the operator job {}'s launch was refused: {error}",
                    launch.job_id
                );
            }
            Err(reason)
        }
    }
}

#[doc(hidden)]
pub fn enqueue_or_start(
    orch: &Orchestrator,
    prepared: &mut PreparedJob,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
) -> Result<bool, String> {
    let backend = backend_for(prepared);
    let capability = backend.runtime_launch_capability(&crate::backends::RuntimeLaunch {
        is_ephemeral_call: false,
        server_instance_key: None,
    })?;
    let needs_network = backend.launch_needs_host_network(
        orch,
        Some(&prepared.project_id),
        prepared.job_model.as_ref().map(Model::as_str),
    );
    let network_hold = if needs_network {
        orch.host_network.offline_hold()
    } else {
        None
    };
    if capability.class == crate::backends::RuntimeClass::StatelessHttp && network_hold.is_none() {
        if !orch.startup_readiness.is_ready() {
            defer_stateless_start(orch, prepared, identity_override, needs_network);
            return Ok(false);
        }
        return start_stateless_now(orch, prepared, identity_override);
    }
    prepared.login_account = configured_login_account(orch, prepared.login_account.take());

    let request_id = format!("ordinary-admission:{}", prepared.run_id);
    let now = chrono::Utc::now().timestamp();
    let session_start = match &prepared.session_start {
        crate::backends::SessionStart::New { session_id } => {
            cairn_core_base::storage::PreparedSessionStart::New {
                session_id: session_id.clone(),
            }
        }
        crate::backends::SessionStart::Resume {
            session_id,
            backend_id,
        } => cairn_core_base::storage::PreparedSessionStart::Resume {
            session_id: session_id.clone(),
            backend_id: backend_id.clone(),
        },
        crate::backends::SessionStart::Fork {
            session_id,
            source_backend_id,
        } => cairn_core_base::storage::PreparedSessionStart::Fork {
            session_id: session_id.clone(),
            source_backend_id: source_backend_id.clone(),
        },
        crate::backends::SessionStart::Snapshot { .. } => {
            return Err(
                "a session snapshot is started only by the rollover runner, never by ordinary admission"
                    .to_string(),
            )
        }
        // WHY: Recovery can replay this intent; native rewind is not idempotent.
        crate::backends::SessionStart::Rewind { .. } => return Err(
            "a native rewind is started only by message replacement, never by ordinary admission"
                .to_string(),
        ),
    };
    let routed_provider =
        crate::credentials::RoutedProvider::for_backend(&backend_key_for(prepared));
    let mut routed_identity = None;
    if identity_override.is_none() {
        if let Some(provider) = routed_provider {
            routed_identity = route_ordinary_launch(
                orch,
                provider,
                &prepared.session_start,
                (&*prepared).into(),
                &prepared.project_id,
                prepared.job_model.as_ref().map(Model::as_str),
            )?;
        }
    }
    let provider_account_id = run_db({
        let db = orch.db.local.clone();
        let session_id = prepared.session_id.clone();
        async move {
            crate::sessions::queries::get(&db, &session_id)
                .await
                .map(|session| session.account_id)
                .map_err(|error| error.to_string())
        }
    })?;
    let placement = match backend.ordinary_placement(
        orch,
        identity_override.as_ref().or(routed_identity.as_ref()),
        prepared.credential_access,
    ) {
        Ok(placement) => placement,
        Err(refusal) => {
            return Err(hold_unread_login(
                orch,
                (&*prepared).into(),
                &backend_key_for(prepared),
                prepared.job_model.as_ref().map(Model::as_str),
                refusal,
            )?)
        }
    };
    let capability = match placement
        .as_ref()
        .and_then(|placement| placement.server_instance_key.clone())
    {
        Some(server_instance_key) => {
            backend.runtime_launch_capability(&crate::backends::RuntimeLaunch {
                is_ephemeral_call: false,
                server_instance_key: Some(server_instance_key),
            })?
        }
        None => capability,
    };
    let mut runtime_capability: cairn_core_base::storage::PreparedRuntimeCapability =
        serde_json::from_value(
            serde_json::to_value(&capability)
                .map_err(|error| format!("serialize ordinary runtime capability: {error}"))?,
        )
        .map_err(|error| format!("convert ordinary runtime capability: {error}"))?;
    runtime_capability.provider = Some(backend_key_for(prepared));
    let snapshot = cairn_core_base::storage::PreparedOrdinaryLaunch {
        launch_branch: prepared.launch_branch.clone(),
        resume_json: prepared.resume_json.clone(),
        initial_input_is_operator: prepared.initial_input_is_operator,
        credential_prompt_allowed: prepared.credential_access
            == crate::credentials::CredentialAccess::PromptAllowed,
        login_account_id: prepared.login_account.clone(),
        request_id: request_id.clone(),
        job_id: prepared.job_id.clone(),
        run_id: prepared.run_id.clone(),
        session_id: prepared.session_id.clone(),
        turn_id: prepared.turn_id.clone(),
        execution_id: prepared.execution_id.clone().unwrap_or_default(),
        prompt: prepared.prompt.clone(),
        reason: prepared.start_reason.clone(),
        session_start,
        model: prepared
            .job_model
            .as_ref()
            .map(|m| m.as_str().to_string())
            .unwrap_or_default(),
        agent_config: serde_json::to_value(&prepared.agent_config)
            .map_err(|error| format!("serialize ordinary agent config: {error}"))?,
        output_schema: prepared
            .artifact_schema_info
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| format!("serialize ordinary output schema: {error}"))?,
        runtime_capability,
        provider_account_id,
        identity_override: identity_override.as_ref().map(|identity| {
            cairn_core_base::storage::PreparedUserIdentity {
                user_id: identity.user_id.clone(),
                email: identity.email.clone(),
                name: identity.name.clone(),
            }
        }),
        origin: prepared.origin,
        created_at: now,
    };
    run_db({
        let dbs = orch.db.clone();
        let run_id = prepared.run_id.clone();
        let turn_id = prepared.turn_id.clone();
        async move {
            let owning = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            owning
                .execute(
                    "UPDATE turns SET run_id=?1 WHERE id=?2 AND state='pending' AND run_id IS NULL",
                    (run_id, turn_id),
                )
                .await
                .map(|_| ())
                .map_err(|error| format!("bind prepared turn to its run: {error}"))
        }
    })?;
    let route = placement.as_ref().map(launch_route);
    run_db({
        let db = orch.db.local.clone();
        let durable_request_id = request_id.clone();
        let lane = capability.lane.0.clone();
        let claim = capability.claim.clone();
        let run_id = prepared.run_id.clone();
        let origin = prepared.origin;
        async move {
            crate::execution::queue::publish_prepared_admission(
                &db,
                cairn_core_base::storage::NewAdmissionRequest {
                    request_id: durable_request_id,
                    workspace_key: WORKSPACE.into(),
                    resource_lane: lane,
                    launch_key: cairn_core_base::storage::ordinary_launch_key(&run_id),
                    resource_claim: cairn_core_base::storage::RuntimeResourceClaim {
                        resident_process_units: claim.resident_process_units,
                        server_instance_key: claim.server_instance_key,
                        logical_stream_units: claim.logical_stream_units,
                        estimated_memory_bytes: claim.estimated_memory_bytes,
                        requires_network: needs_network,
                    },
                    urgent: origin.is_urgent(),
                    now,
                },
                snapshot,
                network_hold,
                route,
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        }
    })?;
    drop(prepared.launch_claim.take());
    promote_private_lane(orch, &capability.lane.0);
    Ok(false)
}

fn start_stateless_now(
    orch: &Orchestrator,
    prepared: &mut PreparedJob,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
) -> Result<bool, String> {
    prepared.login_account = configured_login_account(orch, prepared.login_account.take());
    // WHY: Cold continuation drops its guard before handing off here.
    let launch_lock = orch.job_launch_lock(&prepared.job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if prepared.launch_claim.is_none() {
        prepared.launch_claim = Some(orch.claim_job_launch(&prepared.job_id, &prepared.run_id));
    }
    let owning = run_db({
        let dbs = orch.db.clone();
        let run_id = prepared.run_id.clone();
        async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    run_db({
        let db = owning.clone();
        let run_id = prepared.run_id.clone();
        let turn_id = prepared.turn_id.clone();
        async move {
            db.execute(
                "UPDATE turns SET run_id=?1 WHERE id=?2 AND state='pending' AND run_id IS NULL",
                (run_id, turn_id),
            )
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
        }
    })?;
    let launch_state = load_ordinary_launch_state(owning, &prepared.run_id, &prepared.turn_id)?;
    let refusal = launch_state
        .as_ref()
        .map(|state| state.refusal_reason(&prepared.session_id, &prepared.run_id))
        .unwrap_or(Some("run or turn is no longer launchable"));
    if let Some(reason) = refusal {
        return_undelivered_attention(
            orch,
            &prepared.run_id,
            &prepared.turn_id,
            TurnDelivery::Unknown,
        );
        let withdrawn = settle_unlaunched_run(orch, &prepared.run_id, &prepared.turn_id, reason)?;
        drop(prepared.launch_claim.take());
        drop(launch_guard);
        if withdrawn != Withdrawn::NotOurs {
            log::info!(
                "withdrew stateless launch of run {}: {reason}",
                prepared.run_id
            );
            if let Err(error) = crate::execution::advancement::recompute_job(orch, &prepared.job_id)
            {
                log::warn!(
                    "could not re-derive job {} after withdrawing its stateless launch: {error}",
                    prepared.job_id
                );
            }
        }
        relaunch_kept_replacement(orch, &prepared.job_id, withdrawn);
        return Ok(false);
    }
    let (publish_turn, prepared_turn) = crossbeam_channel::bounded(1);
    orch.start_attempts.open(&prepared.run_id);
    let started =
        super::start_ordinary_session_now(orch, prepared, identity_override, prepared_turn);
    let attempt = orch.start_attempts.take(&prepared.run_id);
    let registration = orch
        .process_state
        .capture_process_identity(&prepared.run_id);
    if let (Err(error), None, Some(attempt)) = (&started, &registration, &attempt) {
        if attempt.login_unavailable {
            log::warn!(
                "job {}'s launch waits for its sign-in: {error}",
                prepared.job_id
            );
            return Err(hold_unserved_launch(
                orch,
                OrdinaryLaunchRef::from(&*prepared)
                    .refused_on(attempt.unavailable_account.as_deref()),
                &cairn_attention::wakes::provider_limits::sign_in_wait(
                    &backend_key_for(prepared),
                    prepared.job_model.as_ref().map(Model::as_str),
                ),
            )?);
        }
    }
    let attached = started.and_then(|()| {
        super::start_prepared_turn_and_publish(
            orch,
            &prepared.turn_id,
            &prepared.run_id,
            registration.as_ref().ok_or_else(|| {
                "stateless process disappeared before prepared turn attachment".to_string()
            })?,
        )
    });
    let owner = match attached {
        Ok(owner) => owner,
        Err(error) => {
            if let Some(identity) = registration.as_ref() {
                orch.process_state
                    .stop_failed_launch(identity, &prepared.turn_id);
            }
            return Err(error);
        }
    };
    super::stale_plan::confirm_delivered(orch, &prepared.turn_id, &prepared.run_id);
    let _ = publish_turn.send(owner);
    Ok(true)
}

fn defer_stateless_start(
    orch: &Orchestrator,
    prepared: &mut PreparedJob,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    needs_network: bool,
) {
    let claim = prepared
        .launch_claim
        .take()
        .unwrap_or_else(|| orch.claim_job_launch(&prepared.job_id, &prepared.run_id));
    let mut deferred = PreparedJob {
        launch_branch: prepared.launch_branch.clone(),
        resume_json: prepared.resume_json.clone(),
        initial_input_is_operator: prepared.initial_input_is_operator,
        credential_access: prepared.credential_access,
        login_account: prepared.login_account.clone(),
        job_id: prepared.job_id.clone(),
        project_id: prepared.project_id.clone(),
        run_id: prepared.run_id.clone(),
        session_id: prepared.session_id.clone(),
        session_start: prepared.session_start.clone(),
        prompt: prepared.prompt.clone(),
        job_model: prepared.job_model.clone(),
        agent_config: prepared.agent_config.clone(),
        artifact_schema_info: prepared.artifact_schema_info.clone(),
        execution_id: prepared.execution_id.clone(),
        turn_id: prepared.turn_id.clone(),
        start_reason: prepared.start_reason.clone(),
        origin: prepared.origin,
        launch_claim: Some(claim),
    };
    let task_orch = orch.clone();
    orch.spawn_blocking_detached(move || {
        let orch = task_orch;
        orch.startup_readiness.wait_ready_blocking();
        let run_id = deferred.run_id.clone();
        let turn_id = deferred.turn_id.clone();
        if needs_network && orch.host_network.offline_hold().is_some() {
            if let Err(error) = enqueue_or_start(&orch, &mut deferred, identity_override) {
                log::warn!("deferred stateless launch of run {run_id} could not wait for the network: {error}");
                terminalize_failed_start(
                    &orch,
                    &run_id,
                    &deferred.session_id,
                    &deferred.job_id,
                    &turn_id,
                    &error,
                    TurnDelivery::Unknown,
                    deferred.launch_claim.take(),
                    None,
                );
            }
            return;
        }
        if let Err(error) = start_stateless_now(&orch, &mut deferred, identity_override) {
            log::warn!("deferred stateless launch of run {run_id} failed to start: {error}");
            terminalize_failed_start(
                &orch,
                &run_id,
                &deferred.session_id,
                &deferred.job_id,
                &turn_id,
                &error,
                TurnDelivery::Unknown,
                deferred.launch_claim.take(),
                None,
            );
        }
    });
}

#[doc(hidden)]
pub fn promote_private_lane(orch: &Orchestrator, lane: &str) {
    let promoter = orch.clone();
    let lane = lane.to_string();
    orch.spawn_blocking_detached(move || {
        if let Err(error) = promote_private_lane_blocking(&promoter, &lane) {
            log::warn!("ordinary admission lane {lane} stopped promoting: {error}");
        }
    });
}

#[doc(hidden)]
pub fn promote_private_lane_blocking(orch: &Orchestrator, lane: &str) -> Result<(), String> {
    let Some(mut pass) = orch.private_lanes.enter_pass(WORKSPACE, lane) else {
        return Ok(());
    };
    loop {
        drain_private_lane(orch, lane)?;
        if !pass.again() {
            return Ok(());
        }
    }
}

fn drain_private_lane(orch: &Orchestrator, lane: &str) -> Result<(), String> {
    let owner = private_lease_owner(orch);
    refresh_prepared_cli_gates(orch, lane)?;
    loop {
        if !orch.startup_readiness.is_ready() {
            orch.private_lanes.record(
                WORKSPACE,
                lane,
                super::private_lane::private_lane_budget(orch),
                Some(cairn_core_base::storage::LaneShortfall::StartupRecovery),
            );
            return Ok(());
        }
        let db = orch.db.local.clone();
        let lane_owned = lane.to_string();
        let owner = owner.clone();
        let ramp_admission = super::private_lane::boot_ramp_active(orch)
            .then(|| orch.private_lanes.lock_ramp_admission());
        let spawn_window = super::private_lane::boot_ramp_window(orch);
        let budget = super::private_lane::private_lane_budget(orch);
        if budget.memory.is_none() {
            let in_flight_requests = lane_starts_in_flight(orch, lane)?;
            if in_flight_requests > 0 {
                orch.private_lanes.record(
                    WORKSPACE,
                    lane,
                    budget,
                    Some(cairn_core_base::storage::LaneShortfall::MemoryUnmeasured {
                        in_flight_requests,
                    }),
                );
                return Ok(());
            }
        }
        let floor = orch.process_floor_refusal();
        let offline = orch.host_network.offline_hold();
        let room = cairn_core_base::storage::SharedServerRoom::new(orch.codex_pool.joinable_keys())
            .with_released_threads(orch.codex_pool.released_thread_ids());
        let lease_room = room.clone();
        let now = chrono::Utc::now().timestamp();
        let decision = run_db(async move {
            cairn_core_base::storage::lease_next_admission_within(
                &db,
                WORKSPACE,
                &lane_owned,
                &owner,
                now,
                now + PRIVATE_LEASE_SECONDS,
                budget.capacity(),
                budget.memory,
                spawn_window,
                cairn_core_base::storage::MemoryPriority::Interactive,
                floor.as_ref(),
                offline.as_ref(),
                Some(&lease_room),
            )
            .await
            .map_err(|error| error.to_string())
        })?;
        let lease = match decision {
            cairn_core_base::storage::LeaseDecision::Leased(lease) => {
                orch.private_lanes.record(WORKSPACE, lane, budget, None);
                lease
            }
            cairn_core_base::storage::LeaseDecision::Empty => {
                orch.private_lanes.record(WORKSPACE, lane, budget, None);
                drop(ramp_admission);
                super::calls::promote_queued_call_lanes(orch);
                return Ok(());
            }
            cairn_core_base::storage::LeaseDecision::Blocked {
                head_request_id,
                shortfall,
                in_flight_requests,
            } => {
                orch.private_lanes
                    .record(WORKSPACE, lane, budget, Some(shortfall.clone()));
                drop(ramp_admission);
                if matches!(
                    shortfall,
                    cairn_core_base::storage::LaneShortfall::Ramp { .. }
                ) {
                    super::private_lane::note_ramp_hold(orch, &head_request_id);
                    return Ok(());
                }
                if matches!(
                    shortfall,
                    cairn_core_base::storage::LaneShortfall::HostOffline { .. }
                ) {
                    super::calls::promote_queued_call_lanes(orch);
                    return Ok(());
                }
                if in_flight_requests == 0 {
                    super::private_lane::make_room_for_head(orch, lane, &shortfall);
                }
                return Ok(());
            }
        };
        let snapshot = run_db({
            let db = orch.db.local.clone();
            let id = lease.request_id.clone();
            async move {
                cairn_core_base::storage::get_prepared_ordinary_launch(&db, &id)
                    .await
                    .map_err(|e| e.to_string())
            }
        })?;
        let Some(snapshot) = snapshot else {
            finish(
                orch,
                &OrdinaryLease::Private(lease),
                "cancelled",
                Some("leased ordinary launch has no prepared snapshot"),
            )?;
            continue;
        };
        let (mut lease, mut snapshot) = (lease, snapshot);
        let slot = match pin_shared_slot(orch, &mut lease, &mut snapshot, &room)? {
            SharedSlot::NotPooled => None,
            SharedSlot::Pinned(slot) => Some(slot),
            SharedSlot::Replaced | SharedSlot::Requeued => continue,
        };
        let request_id = lease.request_id.clone();
        let run_id = snapshot.run_id.clone();
        let warms = spawn_window.is_some() && lease.resource_claim.spawns_dedicated_process();
        if warms {
            orch.private_lanes
                .begin_warming(&run_id, lane, &request_id, lease.urgent);
        }
        drop(ramp_admission);
        spawn_leased_start(orch, lane, lease, snapshot, warms, slot);
    }
}

#[doc(hidden)]
pub enum SharedSlot {
    NotPooled,
    Pinned(crate::backends::codex::pool::SlotTicket),
    Replaced,
    Requeued,
}

#[doc(hidden)]
pub fn pin_shared_slot(
    orch: &Orchestrator,
    lease: &mut cairn_core_base::storage::AdmissionRequest,
    snapshot: &mut cairn_core_base::storage::PreparedOrdinaryLaunch,
    room: &cairn_core_base::storage::SharedServerRoom,
) -> Result<SharedSlot, String> {
    let Some(key) = lease.resource_claim.server_instance_key.clone() else {
        return Ok(SharedSlot::NotPooled);
    };
    if crate::backends::codex::pool::split_concrete_key(&key)
        .1
        .is_some()
    {
        return Ok(SharedSlot::NotPooled);
    }
    let slot = match &snapshot.session_start {
        cairn_core_base::storage::PreparedSessionStart::Resume { backend_id, .. } => {
            match orch.codex_pool.reserve_resume_slot(&key, backend_id) {
                Ok(slot) => slot,
                Err(crate::backends::codex::pool::AttachRefused::Held(_)) => {
                    orch.codex_pool.reserve_slot(&key)
                }
                Err(error) => {
                    let reason = error.to_string();
                    let refusal = cairn_models::types::supply::CapacityRefusal {
                        subject: format!(
                            "{}{backend_id}/{key}",
                            cairn_attention::wakes::provider_limits::THREAD_OWNERSHIP_HOLD_PREFIX
                        ),
                        reason: reason.clone(),
                        retry_at: Some(
                            orch.services.clock.now()
                                + crate::backends::codex::pool::SWEEP_INTERVAL.as_secs() as i64,
                        ),
                        retry_account: None,
                    };
                    hold_unserved_launch(orch, (&*snapshot).into(), &refusal)?;
                    if finish(
                        orch,
                        &OrdinaryLease::Private(lease.clone()),
                        "cancelled",
                        Some(&reason),
                    )? {
                        return_undelivered_attention(
                            orch,
                            &snapshot.run_id,
                            &snapshot.turn_id,
                            TurnDelivery::NeverSent,
                        );
                        let owning = owning_db_for_job(orch, &snapshot.job_id)?;
                        super::run_db_borrowed(
                            crate::orchestrator::wakes::settle_supply_held_start(
                                orch,
                                &owning,
                                &snapshot.job_id,
                                &reason,
                            ),
                        )?;
                    }
                    return Ok(SharedSlot::Replaced);
                }
            }
        }
        _ => orch.codex_pool.reserve_slot(&key),
    };
    let was_owner_resume = matches!(
        &snapshot.session_start,
        cairn_core_base::storage::PreparedSessionStart::Resume { backend_id, .. }
            if room.admits_resume(backend_id)
    );
    if slot.new_shard() && (room.admits(&key) || was_owner_resume) {
        drop(slot);
        let readmitted = run_db({
            let db = orch.db.local.clone();
            let request_id = lease.request_id.clone();
            let generation = lease.lease_generation;
            let capability = snapshot.runtime_capability.clone();
            let requires_network = lease.resource_claim.requires_network;
            async move {
                cairn_core_base::storage::readmit_ordinary_launch(
                    &db,
                    &request_id,
                    generation,
                    &capability,
                    requires_network,
                    "pooled",
                    None,
                    chrono::Utc::now().timestamp(),
                )
                .await
                .map_err(|error| error.to_string())
            }
        })?;
        if !readmitted {
            log::info!(
                "ordinary admission {} was replaced before its shared-server slot was pinned",
                lease.request_id
            );
            return Ok(SharedSlot::Replaced);
        }
        log::info!(
            "ordinary admission {} was admitted to join a running shared server, but another open took its last slot first; it is queued again in its place",
            lease.request_id
        );
        return Ok(SharedSlot::Requeued);
    }
    let concrete = slot.concrete_key();
    log::debug!(
        "ordinary admission {} selected Codex server {}",
        lease.request_id,
        slot.server_id()
    );
    let pinned = run_db({
        let db = orch.db.local.clone();
        let request_id = lease.request_id.clone();
        let generation = lease.lease_generation;
        let concrete = concrete.clone();
        async move {
            cairn_core_base::storage::pin_leased_claim(&db, &request_id, generation, &concrete)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    if !pinned {
        log::info!(
            "ordinary admission {} was replaced before its shared-server slot was pinned",
            lease.request_id
        );
        return Ok(SharedSlot::Replaced);
    }
    lease.resource_claim.server_instance_key = Some(concrete.clone());
    snapshot.runtime_capability.claim.server_instance_key = Some(concrete);
    Ok(SharedSlot::Pinned(slot))
}

#[doc(hidden)]
pub fn admission_drifted(
    lease: &cairn_core_base::storage::AdmissionRequest,
    slot: Option<&crate::backends::codex::pool::SlotTicket>,
    now: &crate::backends::OrdinaryPlacement,
) -> bool {
    let admitted = lease.resource_claim.server_instance_key.as_deref();
    match (admitted, now.server_instance_key.as_deref(), slot) {
        (None, None, _) => false,
        (Some(admitted), Some(key), Some(slot)) => {
            admitted != slot.concrete_key() || !slot.matches_pool_key(key) || slot.is_stale()
        }
        _ => true,
    }
}

fn launch_route(
    placement: &crate::backends::OrdinaryPlacement,
) -> (&'static str, Option<&'static str>) {
    let route = if placement.server_instance_key.is_some() {
        "pooled"
    } else {
        "dedicated"
    };
    (route, placement.pool_ineligible_reason)
}

#[doc(hidden)]
pub const MAX_POOL_REPLACEMENTS: u8 = 3;

#[doc(hidden)]
pub fn readmit(
    orch: &Orchestrator,
    owning: &Arc<cairn_core_base::storage::LocalDb>,
    lease: &cairn_core_base::storage::AdmissionRequest,
    snapshot: &cairn_core_base::storage::PreparedOrdinaryLaunch,
    backend_name: &str,
    placement: crate::backends::OrdinaryPlacement,
    launch_guard: std::sync::MutexGuard<'_, ()>,
) -> Result<bool, String> {
    let admitted = &snapshot.runtime_capability;
    if admitted.pool_replacements >= MAX_POOL_REPLACEMENTS {
        let reason = "Codex pool placement kept changing before launch";
        if held_launch_kind(owning, &snapshot.job_id, &snapshot.reason)?.is_none() {
            return park_prepared_launch(orch, lease, "pool_drift", reason, launch_guard);
        }
        let refused = cairn_attention::wakes::provider_limits::SupplyRefusal {
            job_id: snapshot.job_id.clone(),
            kind: if snapshot.reason == TurnStartReason::Initial {
                cairn_attention::wakes::provider_limits::HoldKind::Launch
            } else {
                cairn_attention::wakes::provider_limits::HoldKind::Resume
            },
            backend: backend_name.to_ascii_lowercase(),
            run_id: Some(snapshot.run_id.clone()),
            turn_id: Some(snapshot.turn_id.clone()),
            refusal: cairn_models::types::supply::CapacityRefusal {
                subject: format!("{backend_name}/{}", snapshot.model),
                reason: reason.into(),
                retry_at: None,
                retry_account: None,
            },
            now: chrono::Utc::now().timestamp(),
        };
        let resume_json = snapshot.resume_json.clone();
        let owning = owning.clone();
        run_db(async move {
            cairn_attention::wakes::provider_limits::arm_operator_supply_hold(
                &owning,
                refused,
                resume_json,
            )
            .await
        })?;
        return Err(reason.into());
    }
    let backend = crate::backends::backend_for_name(Some(backend_name));
    let capability = backend.runtime_launch_capability(&crate::backends::RuntimeLaunch {
        is_ephemeral_call: false,
        server_instance_key: placement.server_instance_key.clone(),
    })?;
    let mut capability: cairn_core_base::storage::PreparedRuntimeCapability =
        serde_json::from_value(
            serde_json::to_value(&capability)
                .map_err(|error| format!("serialize ordinary runtime capability: {error}"))?,
        )
        .map_err(|error| format!("convert ordinary runtime capability: {error}"))?;
    capability.provider = admitted.provider.clone();
    capability.pool_replacements = admitted.pool_replacements + 1;
    let (route, reason) = launch_route(&placement);
    let readmitted = run_db({
        let db = orch.db.local.clone();
        let request_id = lease.request_id.clone();
        let generation = lease.lease_generation;
        let requires_network = lease.resource_claim.requires_network;
        async move {
            cairn_core_base::storage::readmit_ordinary_launch(
                &db,
                &request_id,
                generation,
                &capability,
                requires_network,
                route,
                reason,
                chrono::Utc::now().timestamp(),
            )
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    drop(launch_guard);
    if !readmitted {
        return Err(format!(
            "ordinary admission {} lease was replaced before its re-admission",
            lease.request_id
        ));
    }
    log::info!(
        "ordinary admission {} re-admitted before its start: it now runs {route}{}",
        lease.request_id,
        reason
            .map(|reason| format!(" ({reason})"))
            .unwrap_or_default()
    );
    Ok(false)
}

#[allow(clippy::too_many_arguments)]
fn reroute_unserved_pin(
    orch: &Orchestrator,
    lease: &cairn_core_base::storage::AdmissionRequest,
    provider: crate::credentials::RoutedProvider,
    session_id: &str,
    run_id: &str,
    project_id: &str,
    requested_model: Option<&str>,
    pinned: &str,
) -> Result<Option<(Option<String>, cairn_core_base::identity::RuntimeIdentity)>, String> {
    if matches!(provider, crate::credentials::RoutedProvider::Agy) {
        return Ok(None);
    }
    let snapshot_account = crate::orchestrator::session::snapshot_account_override(orch, run_id)?;
    let Ok(Some(identity)) = crate::orchestrator::session::resolve_routed_session_identity(
        orch,
        provider,
        session_id,
        Some(project_id),
        requested_model,
        snapshot_account.as_deref(),
    ) else {
        return Ok(None);
    };
    let api_key = match provider {
        crate::credentials::RoutedProvider::Agy => return Ok(None),
        crate::credentials::RoutedProvider::Claude => match &identity.claude_auth {
            None => return Ok(None),
            Some(auth) => matches!(auth, crate::credentials::ClaudeAuth::ApiKey(_)),
        },
        crate::credentials::RoutedProvider::Codex => match &identity.codex_auth {
            None => return Ok(None),
            Some(auth) => matches!(auth, crate::credentials::CodexAuth::ApiKey(_)),
        },
    };
    let session_pin = run_db({
        let db = orch.db.local.clone();
        let session_id = session_id.to_string();
        async move {
            crate::sessions::queries::get(&db, &session_id)
                .await
                .map(|session| session.account_id)
                .map_err(|error| error.to_string())
        }
    })?;
    // WHY: the API-key fallback pins no session. A row left naming no account
    // would resolve differently at its next lease than it was placed here.
    let account = session_pin.unwrap_or_else(|| pinned.to_string());
    if account != pinned {
        let repinned = run_db({
            let db = orch.db.local.clone();
            let request_id = lease.request_id.clone();
            let generation = lease.lease_generation;
            let account = account.clone();
            async move {
                cairn_core_base::storage::repin_prepared_launch_account(
                    &db,
                    &request_id,
                    generation,
                    Some(&account),
                )
                .await
                .map_err(|error| error.to_string())
            }
        })?;
        if !repinned {
            return Err(format!(
                "ordinary admission {} lease was replaced before its account re-route",
                lease.request_id
            ));
        }
    }
    log::info!(
        "ordinary admission {} re-routed from unavailable account {pinned} to {}",
        lease.request_id,
        if api_key {
            "the API-key fallback".to_string()
        } else {
            format!("account {account}")
        }
    );
    Ok(Some((Some(account), identity)))
}

fn lane_starts_in_flight(orch: &Orchestrator, lane: &str) -> Result<u64, String> {
    let db = orch.db.local.clone();
    let lane = lane.to_string();
    run_db(async move {
        cairn_core_base::storage::lane_occupancy(&db, WORKSPACE)
            .await
            .map(|lanes| {
                lanes
                    .into_iter()
                    .find(|occupancy| occupancy.lane == lane)
                    .map_or(0, |occupancy| occupancy.in_flight_requests)
            })
            .map_err(|error| error.to_string())
    })
}

fn spawn_leased_start(
    orch: &Orchestrator,
    lane: &str,
    lease: cairn_core_base::storage::AdmissionRequest,
    snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
    warms: bool,
    slot: Option<crate::backends::codex::pool::SlotTicket>,
) {
    let in_flight = orch.private_lanes.start_in_flight();
    let starter = orch.clone();
    let lane = lane.to_string();
    orch.spawn_blocking_detached(move || {
        let orch = starter;
        let request_id = lease.request_id.clone();
        let run_id = snapshot.run_id.clone();
        let started = start_leased_on(&orch, OrdinaryLease::Private(lease), snapshot, slot);
        if warms {
            super::private_lane::settle_warming_start(&orch, &run_id, &started);
        }
        if let Err(error) = started {
            log::warn!("ordinary admission {request_id} failed to start: {error}");
        }
        if let Err(error) = promote_private_lane_blocking(&orch, &lane) {
            log::warn!("ordinary admission lane {lane} stopped promoting: {error}");
        }
        drop(in_flight);
    });
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn start_leased_for_test(
    orch: &Orchestrator,
    lease: cairn_core_base::storage::AdmissionRequest,
    snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
    slot: Option<crate::backends::codex::pool::SlotTicket>,
) -> Result<bool, String> {
    start_leased_on(orch, OrdinaryLease::Private(lease), snapshot, slot)
}

fn start_leased_on(
    orch: &Orchestrator,
    lease: OrdinaryLease,
    snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
    slot: Option<crate::backends::codex::pool::SlotTicket>,
) -> Result<bool, String> {
    let run_id = snapshot.run_id.clone();
    let session_id = snapshot.session_id.clone();
    let job_id = snapshot.job_id.clone();
    let turn_id = snapshot.turn_id.clone();
    let replay = snapshot.clone();
    let mut registration = None;
    orch.start_attempts.open(&run_id);
    let result = start_leased_inner(orch, &lease, snapshot, slot, &mut registration);
    let attempt = orch.start_attempts.take(&run_id);
    if let Err(error) = &result {
        let launch_lock = orch.job_launch_lock(&job_id);
        let launch_guard = launch_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        orch.process_state.revoke_pending_admission_claim(
            &run_id,
            lease.request_id(),
            lease.generation(),
        );
        let newer_turn = registration.as_ref().is_some_and(|identity| {
            orch.process_state
                .capture_turn_owner_for_identity(identity)
                .is_some_and(|owner| owner.turn_id() != turn_id)
        });
        let outage = (!newer_turn && registration.is_none())
            .then(|| {
                attempt
                    .as_ref()
                    .and_then(|attempt| host_offline::attributable_outage(orch, attempt))
            })
            .flatten();
        if !newer_turn && outage.is_none() {
            let state = if registration.is_some() {
                "released"
            } else {
                "failed"
            };
            match finish(orch, &lease, state, Some(error)) {
                Ok(false) if registration.is_none() => return result,
                Ok(_) => {}
                Err(finish_error) => {
                    return Err(format!(
                        "{error}; additionally failed to terminalize admission lease: {finish_error}"
                    ));
                }
            }
            if let Some(identity) = registration.as_ref() {
                orch.process_state.stop_failed_launch(identity, &turn_id);
            }
        }
        drop(launch_guard);
        if let (Some(episode), Some(attempt)) = (outage.as_deref(), attempt.as_ref()) {
            let owed = host_offline::owe_successor(orch, &replay, episode, error, attempt)
                .unwrap_or_else(|owe_error| {
                    log::warn!(
                        "could not owe run {run_id} a successor after this machine's outage: {owe_error}"
                    );
                    false
                });
            let state = if owed { "cancelled" } else { "failed" };
            if let Err(finish_error) = finish(orch, &lease, state, Some(error)) {
                if !owed {
                    return Err(format!(
                        "{error}; additionally failed to terminalize admission lease: {finish_error}"
                    ));
                }
                log::warn!(
                    "ordinary admission {run_id} lease was not journalled after its outage: {finish_error}"
                );
            }
            if owed {
                host_offline::launch_owed_successor(orch, &run_id);
                return Ok(false);
            }
        }
        terminalize_failed_start(
            orch,
            &run_id,
            &session_id,
            &job_id,
            &turn_id,
            error,
            TurnDelivery::Unknown,
            None,
            attempt.as_ref(),
        );
    }
    result
}

fn session_start_of(
    start: cairn_core_base::storage::PreparedSessionStart,
) -> crate::backends::SessionStart {
    match start {
        cairn_core_base::storage::PreparedSessionStart::New { session_id } => {
            crate::backends::SessionStart::New { session_id }
        }
        cairn_core_base::storage::PreparedSessionStart::Resume {
            session_id,
            backend_id,
        } => crate::backends::SessionStart::Resume {
            session_id,
            backend_id,
        },
        cairn_core_base::storage::PreparedSessionStart::Fork {
            session_id,
            source_backend_id,
        } => crate::backends::SessionStart::Fork {
            session_id,
            source_backend_id,
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailedLaunch {
    Warm,
    Cold,
    ReturnedToPending,
}

pub(crate) async fn fail_launch_turn(
    conn: &cairn_db::storage::TrackedConnection,
    event: &crate::transcripts::stream_store::EventInsert,
    reason: &str,
    launch: FailedLaunch,
    now: i64,
) -> cairn_core_base::storage::DbResult<bool> {
    let cold_start = launch != FailedLaunch::Warm;
    let turn_id = event
        .turn_id
        .as_deref()
        .expect("launch failure has an exact turn");
    let changed = conn
        .execute(
            "UPDATE turns SET state='failed', run_id=?4, failure_reason=?1, ended_at=?2, updated_at=?2
         WHERE id=?3 AND (run_id=?4 OR (?7 AND run_id IS NULL)) AND session_id=?5 AND
           (state='running' OR (?6 AND
             (state='pending' OR (state='cancelled' AND end_reason='launch_refused'))))",
            cairn_db::turso::params![
                reason,
                now,
                turn_id,
                event.run_id.as_str(),
                event.session_id.as_deref(),
                cold_start,
                launch == FailedLaunch::ReturnedToPending,
            ],
        )
        .await?;
    if changed == 0 {
        return Ok(false);
    }

    use cairn_db::stored_status::notifications as stored;
    if cold_start {
        let _ = stored::launch_turn_failed(conn, turn_id, reason, now).await?;
    } else {
        let _ = stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator).await?;
    }
    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
        conn,
        turn_id,
        cairn_db::stored_status::jobs::HeadTurn::Idle,
        now,
    )
    .await?;
    crate::transcripts::stream_store::insert_event_conn(conn, event).await?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn terminalize_failed_start(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    job_id: &str,
    turn_id: &str,
    error: &str,
    delivery: TurnDelivery,
    launch_claim: Option<crate::orchestrator::JobLaunchClaim>,
    attempt: Option<&crate::backends::start_attempt::StartAttempt>,
) {
    let start_phase = attempt.map(|attempt| attempt.phase.as_str());
    let handshake_started_at = attempt.and_then(|attempt| attempt.handshake_started_at);
    let launch_lock = orch.job_launch_lock(job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let delivery = match attempt {
        Some(attempt) => attempt
            .input_never_accepted()
            .then_some(TurnDelivery::NeverSent),
        None => Some(delivery),
    };
    if let Some(delivery) = delivery {
        return_undelivered_attention(orch, run_id, turn_id, delivery);
    }
    if orch
        .claimed_launch_run(job_id)
        .is_some_and(|claimed| claimed != run_id)
    {
        return;
    }
    let preserve_run = orch.process_state.has_process(run_id) != Some(false);
    let event = crate::orchestrator::session::turn_error_event(
        run_id,
        Some(session_id),
        Some(turn_id.to_string()),
        error,
    );
    use crate::runs::durable_suspend::LostInput;
    let input = attempt.map(|attempt| {
        if !attempt.reached_input() {
            LostInput::NotSent
        } else if attempt.input_refused {
            LostInput::Refused
        } else {
            LostInput::Unconfirmed
        }
    });
    let handed_back = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failed = run_db({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })
    .and_then(|owning| {
        let handed_back = handed_back.clone();
        let kept = input.map(|input| {
            super::lifecycle::results_to_keep(orch, &owning, turn_id, error, input)
                .returning_claims()
        });
        let error = error.to_string();
        let turn_id = turn_id.to_string();
        let run_id = run_id.to_string();
        let job_id = job_id.to_string();
        run_db(async move {
            let now = chrono::Utc::now().timestamp();
            // WHY: a restored hold sends the same prompt again, which only an input that was never
            // taken allows. A refused wait result fails its turn instead, and is kept.
            let restores_hold = match input {
                None | Some(LostInput::NotSent) => true,
                Some(LostInput::Deferred) => true,
                Some(LostInput::Unconfirmed) => false,
                Some(LostInput::Refused) => {
                    crate::runs::durable_suspend::answers_a_wait(&owning, &turn_id).await?.is_none()
                }
            };
            let preserve_hold = preserve_run || !restores_hold;
            let held = !preserve_hold
                && cairn_attention::wakes::provider_limits::restore_provider_hold_after_admission_failure(
                    &owning, std::sync::Arc::new(crate::attention_host::CoreRecipients), &turn_id, now, &error,
                ).await?;
            handed_back.store(held, std::sync::atomic::Ordering::Release);
            let published_turn_id = turn_id.clone();
            let recorded = owning.write(move |conn| {
                let error = error.clone();
                let turn_id = turn_id.clone();
                let run_id = run_id.clone();
                let job_id = job_id.clone();
                let event = event.clone();
                let kept = kept.clone();
                Box::pin(async move {
                    let hold = if preserve_hold {
                        None
                    } else {
                        cairn_attention::wakes::provider_limits::active_supply_hold_conn(conn, &job_id)
                            .await?
                            .filter(|hold| {
                                !held
                                    || (hold.turn_id.as_deref() == Some(turn_id.as_str())
                                        && hold.resume_gate.as_deref()
                                            == Some(cairn_attention::wakes::provider_limits::RESUME_GATE_LAUNCH_FAILED))
                            })
                    };
                    if let Some(hold) = hold {
                        cairn_attention::wakes::provider_limits::record_supply_held_start_conn(
                            conn,
                            &job_id,
                            Some(cairn_attention::wakes::provider_limits::RefusedLaunch {
                                run_id: &run_id,
                                turn_id: &turn_id,
                            }),
                            &hold.id,
                            &error,
                            now,
                        ).await?;
                        return Ok(false);
                    }
                    let recorded = !held
                        && crate::runs::durable_suspend::fail_turn_keeping_results_conn(
                            conn, &event, &error, FailedLaunch::Cold, kept.as_ref(), now,
                        )
                        .await?;
                    if !preserve_run {
                        conn.execute(
                            "UPDATE runs SET status='crashed',error_message=?1,exit_reason='session_start_failed',
                             exited_at=?2,updated_at=?2,start_phase=?5,handshake_started_at=?6
                             WHERE id=?3 AND status IN ('starting','live')
                             AND NOT EXISTS (SELECT 1 FROM turns WHERE run_id=?3 AND id!=?4 AND state IN ('pending','running'))",
                            cairn_db::turso::params![
                                error.as_str(),
                                now,
                                run_id.as_str(),
                                turn_id.as_str(),
                                start_phase,
                                handshake_started_at
                            ],
                        ).await?;
                    }
                    Ok(recorded)
                })
            }).await.map_err(|error| error.to_string())?;
            let change = crate::notify::turn_db_change_for_id(&owning, &published_turn_id, "update").await;
            Ok::<_, String>((change, recorded))
        })
    });
    drop(launch_claim);
    drop(launch_guard);
    match failed {
        Ok((change, recorded)) => {
            if recorded {
                crate::orchestrator::session::publish_turn_error_event(
                    orch,
                    run_id,
                    Some(session_id),
                );
            }
            let _ = orch.services.emitter.emit("db-change", change);
            if let Err(error) = crate::execution::advancement::recompute_job(orch, job_id) {
                log::error!("could not recompute job {job_id} after launch failure: {error}");
            }
            super::wake_waiters_of_settled_job(orch, job_id, (!preserve_run).then_some(run_id));
        }
        Err(mark_error) => {
            log::error!("could not mark promoted job {job_id} start failed: {mark_error}");
            if handed_back.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            crate::runs::durable_suspend::record_loss_later(
                orch,
                crate::runs::durable_suspend::LostTurn {
                    run_id: run_id.to_string(),
                    turn_id: turn_id.to_string(),
                    reason: error.to_string(),
                    launch: FailedLaunch::Cold,
                    lost: input.unwrap_or(LostInput::NotSent),
                    returns_claims: true,
                },
            );
        }
    }
}

#[doc(hidden)]
pub fn start_leased_inner(
    orch: &Orchestrator,
    lease: &OrdinaryLease,
    mut snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
    slot: Option<crate::backends::codex::pool::SlotTicket>,
    registration: &mut Option<crate::agent_process::process::ProcessIdentity>,
) -> Result<bool, String> {
    let launch_lock = orch.job_launch_lock(&snapshot.job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if snapshot.origin.is_urgent() {
        if claim_launch(orch, &snapshot, || Ok(()))?.is_none() {
            transition(orch, lease, "leased", "queued")?;
            return Ok(false);
        }
    } else if !snapshot.execution_id.is_empty() {
        let blocked = cairn_core_base::storage::run_db_blocking(|| async {
            let (_queue, boundary) =
                crate::execution::queue::displacement_boundary(orch, &snapshot.execution_id)
                    .await?;
            if boundary.is_some() {
                transition(orch, lease, "leased", "queued")?;
                return Ok(true);
            }
            let judged = crate::execution::pacing::grant_id(orch, &snapshot.execution_id).await?;
            let refused = crate::execution::pacing::fence(
                orch,
                &snapshot.execution_id,
                &snapshot.job_id,
                Some(&snapshot.turn_id),
                snapshot.provider_account_id.as_deref(),
            )
            .await
            .is_err();
            if refused {
                if let Some(grant) = judged {
                    cairn_core_base::storage::record_paced_refusal(
                        &orch.db.local,
                        lease.request_id(),
                        &grant,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                }
                transition(orch, lease, "leased", "queued")?;
            }
            Ok(refused)
        })?;
        if blocked {
            return Ok(false);
        }
    }
    if let Some(warm_run_id) = orch
        .process_state
        .find_warm_by_session(&snapshot.session_id)
        .filter(|warm| !orch.process_state.is_retiring(warm))
    {
        if !orch.process_state.input_unconfirmed(&warm_run_id) {
            return resume_warm_race(orch, lease, &snapshot, &warm_run_id, launch_guard);
        }
        if let Err(deferred) =
            super::lifecycle::replace_unconfirmed_process(orch, &snapshot.job_id, &warm_run_id)
        {
            return withdraw_behind_unconfirmed_turn(
                orch,
                lease,
                &snapshot,
                launch_guard,
                &deferred,
            );
        }
    }
    if let Some(occupant) = orch
        .process_state
        .find_process_by_session(&snapshot.session_id)
        .filter(|occupant| !reap_stale_occupant(orch, occupant))
    {
        log::info!(
            "ordinary admission of run {} defers to same-session process {}",
            &snapshot.run_id[..snapshot.run_id.len().min(8)],
            &occupant[..occupant.len().min(8)]
        );
        return withdraw_unlaunched(
            orch,
            lease,
            &snapshot,
            launch_guard,
            "same-session process is not warm and idle",
        );
    }
    if orch
        .claimed_launch_run(&snapshot.job_id)
        .is_some_and(|claimed| claimed != snapshot.run_id)
    {
        return withdraw_unlaunched(
            orch,
            lease,
            &snapshot,
            launch_guard,
            "session already has a process or competing launch",
        );
    }
    let owning = run_db({
        let dbs = orch.db.clone();
        let run_id = snapshot.run_id.clone();
        async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let launch_state =
        load_ordinary_launch_state(owning.clone(), &snapshot.run_id, &snapshot.turn_id)?;
    let refusal = launch_state
        .as_ref()
        .map(|state| state.refusal_reason(&snapshot.session_id, &snapshot.run_id))
        .unwrap_or(Some("run or turn is no longer launchable"));
    if let Some(reason) = refusal {
        return withdraw_unlaunched(orch, lease, &snapshot, launch_guard, reason);
    }
    let project_id = launch_state
        .expect("launchable state was checked")
        .project_id;
    let OrdinaryLease::Private(private) = lease;
    if private.resource_claim.requires_network {
        if let Some(hold) = orch.host_network.offline_hold() {
            return hold_for_host_network(orch, private, &hold, launch_guard);
        }
    }
    if private.resource_claim.spawns_dedicated_process() {
        if let Some(floor) = orch.process_floor_refusal() {
            transition(orch, lease, "leased", "queued")?;
            orch.private_lanes.record(
                WORKSPACE,
                &private.resource_lane,
                super::private_lane::private_lane_budget(orch),
                Some(cairn_core_base::storage::LaneShortfall::PipeHealth {
                    assessment: floor.clone(),
                }),
            );
            log::info!(
                "ordinary admission {} returned to the queue before its spawn: {}",
                private.request_id,
                floor.describe()
            );
            drop(launch_guard);
            return Ok(false);
        }
    }
    let credential_access = prepared_credential_access(snapshot.credential_prompt_allowed);
    let prompt = snapshot.prompt.clone();
    let session_start = session_start_of(snapshot.session_start.clone());
    let agent_config: Option<AgentConfig> =
        serde_json::from_value(snapshot.agent_config.clone())
            .map_err(|e| format!("restore ordinary agent config: {e}"))?;
    let output: Option<OutputSchemaInfo> = snapshot
        .output_schema
        .clone()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| format!("restore ordinary output schema: {e}"))?;
    let model = (!snapshot.model.is_empty()).then(|| Model::new(&snapshot.model));
    let backend_name = crate::backends::effective_backend_name(
        agent_config
            .as_ref()
            .and_then(|config| config.selection.as_ref()),
        model.as_ref().map(Model::as_str),
    )
    .unwrap_or_else(|| "claude".into());
    if let Some(cli) = crate::orchestrator::models::managed_cli_backend(&backend_name) {
        let tool = cli.tool(&orch.models_runtime().managed);
        if let Some(reason) = tool.integration_update_reason() {
            drop(slot);
            let Some(kind) = held_launch_kind(&owning, &snapshot.job_id, &snapshot.reason)? else {
                return park_prepared_launch(orch, private, cli.backend(), &reason, launch_guard);
            };
            super::hold_refused_launch(
                &owning,
                &snapshot.job_id,
                kind,
                Some(&snapshot.run_id),
                Some(&snapshot.turn_id),
                &cairn_models::types::supply::CapacityRefusal {
                    subject: cairn_attention::wakes::provider_limits::integration_update_subject(
                        &format!("{backend_name}/{}", snapshot.model),
                    ),
                    reason: reason.clone(),
                    retry_at: None,
                    retry_account: None,
                },
                snapshot.resume_json.as_deref(),
            )?;
            if tool.installed().is_some() {
                orch.supply_changed().notify_one();
            }
            return Err(reason);
        }
    }
    let routed_provider =
        crate::credentials::RoutedProvider::for_backend(&backend_name.to_ascii_lowercase());
    if let Some(crate::orchestrator::session::RouteRefusal::NoSupply(wait)) = routed_provider
        .and_then(|provider| {
            crate::orchestrator::session::unreadable_accounts(
                orch,
                provider,
                model.as_ref().map(Model::as_str),
            )
        })
    {
        return Err(hold_unserved_launch(orch, (&snapshot).into(), &wait)?);
    }
    snapshot.login_account_id = configured_login_account(orch, snapshot.login_account_id.take());
    let waited = match routed_provider {
        Some(provider) => waited_login_identity(
            orch,
            provider,
            &project_id,
            snapshot.login_account_id.as_deref(),
        )?,
        None => None,
    };
    let mut identity_override = match (snapshot.provider_account_id.clone(), routed_provider) {
        _ if waited.is_some() => waited,
        (Some(account_id), Some(provider)) => {
            let requested_model = model.as_ref().map(Model::as_str);
            if let Some(identity) = orch.resolve_available_routed_account(
                provider,
                Some(&project_id),
                &account_id,
                requested_model,
            ) {
                Some(identity)
            } else if let Some((account, identity)) = reroute_unserved_pin(
                orch,
                private,
                provider,
                &snapshot.session_id,
                &snapshot.run_id,
                &project_id,
                requested_model,
                &account_id,
            )? {
                snapshot.provider_account_id = account;
                Some(identity)
            } else {
                let text = format!(
                    "prepared ordinary launch account {account_id} is no longer available for {backend_name}"
                );
                let policy = crate::orchestrator::session::AccountPolicy::resolve(
                    orch,
                    provider,
                    Some(&project_id),
                    crate::orchestrator::session::snapshot_account_override(
                        orch,
                        &snapshot.run_id,
                    )?
                    .as_deref(),
                );
                if let crate::orchestrator::session::RouteRefusal::NoSupply(refusal) =
                    crate::orchestrator::session::routing_refusal(
                        orch,
                        provider,
                        Some(&project_id),
                        policy.explicit_id(),
                        requested_model,
                        text.clone(),
                    )
                {
                    hold_unserved_launch(orch, (&snapshot).into(), &refusal)?;
                }
                return Err(text);
            }
        }
        (Some(account_id), None) => {
            return Err(format!(
                "prepared ordinary launch account {account_id} has no routed provider for {backend_name}"
            ));
        }
        (None, Some(provider)) if snapshot.identity_override.is_none() => route_ordinary_launch(
            orch,
            provider,
            &session_start,
            (&snapshot).into(),
            &project_id,
            model.as_ref().map(Model::as_str),
        )?,
        (None, _) => None,
    };
    if let Some(metadata) = snapshot.identity_override.clone() {
        let identity = identity_override.get_or_insert_with(|| {
            orch.resolve_identity_for_project(Some(&project_id), None)
                .unwrap_or_else(|| cairn_core_base::identity::RuntimeIdentity {
                    user_id: metadata.user_id.clone(),
                    email: metadata.email.clone(),
                    name: metadata.name.clone(),
                    claude_auth: None,
                    codex_auth: None,
                    github_token: None,
                })
        });
        apply_prepared_identity_metadata(identity, metadata);
    }
    let hold_unread = |refusal| {
        hold_unread_login(
            orch,
            (&snapshot).into(),
            &backend_name,
            Some(snapshot.model.as_str()).filter(|model| !model.is_empty()),
            refusal,
        )
    };
    let placement = match crate::backends::backend_for_name(Some(&backend_name)).ordinary_placement(
        orch,
        identity_override.as_ref(),
        credential_access,
    ) {
        Ok(placement) => placement,
        Err(refusal) => return Err(hold_unread(refusal)?),
    };
    if let Some(placement) = placement.as_ref() {
        if admission_drifted(private, slot.as_ref(), placement) {
            drop(slot);
            return readmit(
                orch,
                &owning,
                private,
                &snapshot,
                &backend_name,
                placement.clone(),
                launch_guard,
            );
        }
    }
    let claim = || transition(orch, lease, "leased", "starting");
    if claim_launch(orch, &snapshot, claim)?.is_none() {
        transition(orch, lease, "leased", "queued")?;
        drop(launch_guard);
        return Ok(false);
    }
    let admission_claim = crate::agent_process::process::ProcessAdmissionClaim {
        request_id: lease.request_id().to_string(),
        workspace_key: lease.workspace_key(),
        launch_key: lease.launch_key().to_string(),
        owner: lease.owner()?,
        generation: lease.generation(),
    };
    orch.process_state
        .prepare_admission_claim(snapshot.run_id.clone(), admission_claim.clone());
    let request = private;
    orch.admission_renewal
        .register(super::admission_renewal::RenewedLease {
            request_id: request.request_id.clone(),
            owner: request
                .lease_owner
                .clone()
                .ok_or_else(|| "private ordinary lease has no owner".to_string())?,
            generation: request.lease_generation,
            lease_seconds: PRIVATE_LEASE_SECONDS,
            still_current: Some(snapshot.run_id.clone()),
        });
    let claim = orch.claim_job_launch(&snapshot.job_id, &snapshot.run_id);
    let admitted_slot = slot.map(|slot| orch.codex_pool.admit(&snapshot.run_id, slot));
    let (publish_turn, prepared_turn) = crossbeam_channel::bounded(1);
    let result = start_ordinary_session(
        orch,
        &snapshot.run_id,
        &prompt,
        session_start,
        model,
        agent_config.as_ref(),
        output.as_ref(),
        Some(&snapshot.execution_id),
        identity_override.clone(),
        super::lifecycle::prepared_launch_author(
            snapshot.initial_input_is_operator,
            snapshot.resume_json.as_deref(),
        ),
        snapshot.launch_branch.as_ref(),
        prepared_turn,
        credential_access,
        snapshot.login_account_id.clone(),
    );
    *registration = orch
        .process_state
        .capture_admitted_process_identity(&snapshot.run_id, &admission_claim);
    drop(claim);
    drop(admitted_slot);
    if registration.is_none()
        && result.as_ref().is_err_and(|error| {
            error == crate::backends::codex::POOL_KEY_DRIFT
                || (error == crate::backends::codex::pool::RESUME_OWNER_GONE && placement.is_some())
        })
    {
        orch.process_state.revoke_pending_admission_claim(
            &snapshot.run_id,
            lease.request_id(),
            lease.generation(),
        );
        let placement = match crate::backends::backend_for_name(Some(&backend_name))
            .ordinary_placement(orch, identity_override.as_ref(), credential_access)
        {
            Ok(placement) => {
                placement.ok_or_else(|| "Codex pool placement is unavailable".to_string())?
            }
            Err(refusal) => return Err(hold_unread(refusal)?),
        };
        return readmit(
            orch,
            &owning,
            private,
            &snapshot,
            &backend_name,
            placement,
            launch_guard,
        );
    }
    match result {
        Ok(()) => {
            let mut pending_turn = super::lifecycle::PendingLaunchTurnGuard::for_turn(
                orch,
                owning.clone(),
                &snapshot.turn_id,
            );
            let owner = super::start_prepared_turn_and_publish(
                orch,
                &snapshot.turn_id,
                &snapshot.run_id,
                registration.as_ref().ok_or_else(|| {
                    "admitted process disappeared before prepared turn attachment".to_string()
                })?,
            )?;
            if let Some(reason) = orch.start_attempts.unconfirmed(&snapshot.run_id) {
                orch.process_state.mark_input_unconfirmed(&snapshot.run_id);
                let kept = super::lifecycle::results_to_keep(
                    orch,
                    &owning,
                    &snapshot.turn_id,
                    &reason,
                    crate::runs::durable_suspend::LostInput::Unconfirmed,
                );
                pending_turn.run_id = Some(owner);
                let _ = pending_turn.check_delivery(
                    &snapshot.session_id,
                    true,
                    Err::<(), _>(crate::backends::stdin::InputDeliveryError::Unconfirmed(
                        reason,
                    )),
                    Some(kept),
                );
                drop(pending_turn);
                transition(orch, lease, "starting", "active")?;
                drop(launch_guard);
                cairn_core_base::storage::run_db_blocking(|| async {
                    crate::runs::durable_suspend::announce_failed_resume(
                        orch,
                        &owning,
                        &snapshot.job_id,
                    )
                    .await;
                    Ok::<_, String>(())
                })?;
                return Ok(true);
            }
            pending_turn.adopted();
            super::stale_plan::confirm_delivered(orch, &snapshot.turn_id, &snapshot.run_id);
            crate::orchestrator::lifecycle::notify_watchdog_successor_started(
                owning,
                &snapshot.run_id,
                &snapshot.turn_id,
            );
            transition(orch, lease, "starting", "active")?;
            let _ = publish_turn.send(owner);
            Ok(true)
        }
        Err(error)
            if registration.is_none()
                && orch
                    .start_attempts
                    .found_login_unavailable(&snapshot.run_id) =>
        {
            log::warn!(
                "job {}'s launch waits for its sign-in: {error}",
                snapshot.job_id
            );
            let requested = Some(snapshot.model.as_str()).filter(|model| !model.is_empty());
            let account = orch.start_attempts.unavailable_account(&snapshot.run_id);
            Err(hold_unserved_launch(
                orch,
                OrdinaryLaunchRef::from(&snapshot).refused_on(account.as_deref()),
                &cairn_attention::wakes::provider_limits::sign_in_wait(&backend_name, requested),
            )?)
        }
        Err(error) => Err(error),
    }
}

fn park_prepared_launch(
    orch: &Orchestrator,
    lease: &cairn_core_base::storage::AdmissionRequest,
    gate: &str,
    reason: &str,
    launch_guard: std::sync::MutexGuard<'_, ()>,
) -> Result<bool, String> {
    let db = orch.db.local.clone();
    let request_id = lease.request_id.clone();
    let generation = lease.lease_generation;
    let (gate, reason) = (gate.to_owned(), reason.to_owned());
    let parked = run_db(async move {
        cairn_core_base::storage::park_prepared_ordinary_launch(
            &db,
            &request_id,
            generation,
            &gate,
            &reason,
            chrono::Utc::now().timestamp(),
        )
        .await
        .map_err(|error| error.to_string())
    })?;
    drop(launch_guard);
    if !parked {
        return Err(format!(
            "ordinary admission {} lease was replaced before its launch hold",
            lease.request_id
        ));
    }
    Ok(false)
}

fn refresh_prepared_cli_gates(orch: &Orchestrator, lane: &str) -> Result<(), String> {
    let managed = orch.models_runtime().managed.clone();
    let db = orch.db.local.clone();
    let lane = lane.to_owned();
    run_db(async move {
        let gates = cairn_core_base::storage::prepared_launch_gates(&db, WORKSPACE, &lane)
            .await
            .map_err(|error| error.to_string())?;
        for backend in gates {
            let Some(cli) = crate::orchestrator::models::managed_cli_backend(&backend) else {
                continue;
            };
            let tool = cli.tool(&managed);
            let reason = tool.integration_update_reason();
            if reason.is_some() || tool.installed().is_some() {
                cairn_core_base::storage::refresh_prepared_cli_gates(
                    &db,
                    WORKSPACE,
                    &lane,
                    &backend,
                    reason.as_deref(),
                )
                .await
                .map_err(|error| error.to_string())?;
            }
        }
        Ok(())
    })
}

pub(super) fn prepared_launch_wait(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<Option<String>, String> {
    let db = orch.db.local.clone();
    let run_id = run_id.to_owned();
    run_db(async move {
        cairn_core_base::storage::prepared_launch_wait_reason(&db, WORKSPACE, &run_id)
            .await
            .map_err(|error| error.to_string())
    })
}

pub(super) fn continue_parked_pool_launch(orch: &Orchestrator, run_id: &str) -> Result<(), String> {
    let db = orch.db.local.clone();
    let run_id = run_id.to_owned();
    let lane = run_db(async move {
        cairn_core_base::storage::continue_prepared_pool_launch(&db, WORKSPACE, &run_id)
            .await
            .map_err(|error| error.to_string())
    })?;
    if let Some(lane) = lane {
        promote_private_lane(orch, &lane);
    }
    Ok(())
}

fn hold_for_host_network(
    orch: &Orchestrator,
    lease: &cairn_core_base::storage::AdmissionRequest,
    hold: &cairn_core_base::storage::HostOfflineHold,
    launch_guard: std::sync::MutexGuard<'_, ()>,
) -> Result<bool, String> {
    let owner = lease
        .lease_owner
        .clone()
        .ok_or_else(|| "private ordinary lease has no owner".to_string())?;
    let returned = run_db({
        let db = orch.db.local.clone();
        let request_id = lease.request_id.clone();
        let generation = lease.lease_generation;
        let episode_id = hold.episode_id.clone();
        async move {
            cairn_core_base::storage::host_network::return_lease_for_host_network(
                &db,
                &request_id,
                &owner,
                generation,
                &episode_id,
                chrono::Utc::now().timestamp(),
            )
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    drop(launch_guard);
    if !returned {
        return Err(format!(
            "ordinary admission {} lease was replaced before its network hold",
            lease.request_id
        ));
    }
    log::info!(
        "ordinary admission {} returned to the queue before its start: this machine has had no network since {}",
        lease.request_id,
        hold.since
    );
    if orch.host_network.offline_hold().is_none() {
        promote_private_lane(orch, &lease.resource_lane);
    }
    Ok(false)
}

#[doc(hidden)]
pub const LAUNCH_SUPERSEDED_EXIT_REASON: &str = "launch_superseded";

fn withdraw_unlaunched(
    orch: &Orchestrator,
    lease: &OrdinaryLease,
    snapshot: &cairn_core_base::storage::PreparedOrdinaryLaunch,
    launch_guard: std::sync::MutexGuard<'_, ()>,
    detail: &str,
) -> Result<bool, String> {
    return_undelivered_attention(
        orch,
        &snapshot.run_id,
        &snapshot.turn_id,
        TurnDelivery::Unknown,
    );
    let withdrawn = settle_unlaunched_run(orch, &snapshot.run_id, &snapshot.turn_id, detail)?;
    let _ = finish(orch, lease, "cancelled", Some(detail))?;
    // WHY: Re-derivation can relaunch the job, and the launch lock is not reentrant.
    drop(launch_guard);
    if withdrawn != Withdrawn::NotOurs {
        log::info!(
            "withdrew promoted launch of run {} for job {} before any process: {detail}",
            &snapshot.run_id[..snapshot.run_id.len().min(8)],
            &snapshot.job_id[..snapshot.job_id.len().min(8)],
        );
        if let Err(error) = crate::execution::advancement::recompute_job(orch, &snapshot.job_id) {
            log::warn!(
                "could not re-derive job {} after withdrawing its launch: {error}",
                snapshot.job_id
            );
        }
    }
    relaunch_kept_replacement(orch, &snapshot.job_id, withdrawn);
    Ok(false)
}

fn reap_stale_occupant(orch: &Orchestrator, occupant: &str) -> bool {
    if !orch.process_state.is_retiring(occupant) && !occupant_is_stale(orch, occupant) {
        return false;
    }
    log::warn!(
        "reaping same-session process {}: it owns no live turn",
        &occupant[..occupant.len().min(8)]
    );
    crate::orchestrator::lifecycle::release_and_stop_process(orch, occupant);
    orch.process_state.get_occupancy(occupant).is_none()
}

pub(crate) fn occupant_is_stale(orch: &Orchestrator, occupant: &str) -> bool {
    let turn = orch.process_state.get_current_turn_id(occupant);
    let rows = run_db({
        let dbs = orch.db.clone();
        let run_id = occupant.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            let run = db
                .query_opt_text("SELECT status FROM runs WHERE id = ?1", (run_id,))
                .await
                .map_err(|e| e.to_string())?;
            let turn = match turn {
                Some(turn) => db
                    .query_opt_text("SELECT state FROM turns WHERE id = ?1", (turn,))
                    .await
                    .map_err(|e| e.to_string())?,
                None => None,
            };
            Ok::<_, String>((run, turn))
        }
    });
    match rows {
        Ok((run, turn)) => {
            run.and_then(|status| status.parse::<crate::models::RunStatus>().ok())
                .is_some_and(|status| !status.is_active())
                || matches!(
                    turn.as_deref(),
                    Some("complete" | "failed" | "cancelled" | "interrupted")
                )
        }
        Err(error) => {
            log::warn!("could not read same-session occupant {occupant}'s rows: {error}");
            false
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Withdrawn {
    NotOurs,
    Settled,
    ReplacementKept { first: bool },
}

fn relaunch_kept_replacement(orch: &Orchestrator, job_id: &str, withdrawn: Withdrawn) {
    if withdrawn != (Withdrawn::ReplacementKept { first: true }) {
        return;
    }
    let lock = orch.job_launch_lock(job_id);
    let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Err(error) =
        super::lifecycle::continue_job_launch_locked_for_replacement(orch, job_id, guard)
    {
        log::warn!("could not relaunch job {job_id}'s withdrawn message replacement: {error}");
    }
}

fn settle_unlaunched_run(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    reason: &str,
) -> Result<Withdrawn, String> {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    let turn_id = turn_id.to_string();
    let reason = reason.to_string();
    let changes = run_db(async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|e| e.to_string())?;
        let settled = db
            .write({
                let run_id = run_id.clone();
                let turn_id = turn_id.clone();
                move |conn| {
                    let run_id = run_id.clone();
                    let turn_id = turn_id.clone();
                    let reason = reason.clone();
                    Box::pin(async move {
                        let now = chrono::Utc::now().timestamp();
                        let changed = conn
                            .execute(
                                "UPDATE runs SET status='exited', exit_reason=?2, exited_at=?3, updated_at=?3 WHERE id=?1 AND status='starting'",
                                cairn_db::turso::params![
                                    run_id.as_str(),
                                    LAUNCH_SUPERSEDED_EXIT_REASON,
                                    now
                                ],
                            )
                            .await?;
                        if changed == 0 {
                            return Ok(Withdrawn::NotOurs);
                        }
                        cairn_db::storage::message_replacements::spend_native_start_for_withdrawn_run_conn(
                            conn, &run_id,
                        )
                        .await?;
                        use cairn_db::storage::message_replacements as journal;
                        let ownership = journal::correction_ownership_conn(conn, &turn_id).await?;
                        if matches!(
                            ownership,
                            CorrectionOwnership::Current | CorrectionOwnership::Blocked
                        ) {
                            let kept = conn.execute(
                                "UPDATE turns SET run_id=NULL, updated_at=?3 WHERE id=?1 AND run_id=?2 AND state='pending'",
                                cairn_db::turso::params![turn_id.as_str(), run_id.as_str(), now],
                            )
                            .await?;
                            conn.on_commit(cairn_db::admission_hint::evidence_changed);
                            if kept == 0 {
                                return Ok(Withdrawn::Settled);
                            }
                            let first = ownership == CorrectionOwnership::Current
                                && journal::installed_for_turn_conn(conn, &turn_id)
                                    .await?
                                    .is_some_and(|operation| {
                                        operation.new_run_id.as_deref() == Some(run_id.as_str())
                                    });
                            return Ok(Withdrawn::ReplacementKept { first });
                        }
                        let cancelled = conn.execute(
                            "UPDATE turns SET state='cancelled', end_reason=?3, failure_reason=?5, ended_at=?4, updated_at=?4 WHERE id=?1 AND run_id=?2 AND (state='pending' OR (state='running' AND start_reason='retry'))",
                            cairn_db::turso::params![
                                turn_id.as_str(),
                                run_id.as_str(),
                                crate::models::TurnEndReason::LaunchRefused.to_string(),
                                now,
                                reason.as_str()
                            ],
                        )
                        .await?;
                        if cancelled > 0 {
                            use cairn_db::stored_status::notifications as stored;
                            let _ = stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator).await?;
                        }
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Idle,
                            now,
                        )
                        .await?;
                        conn.on_commit(cairn_db::admission_hint::evidence_changed);
                        Ok(Withdrawn::Settled)
                    })
                }
            })
            .await
            .map_err(|e| e.to_string())?;
        if settled == Withdrawn::NotOurs {
            return Ok((settled, None));
        }
        Ok((
            settled,
            Some([
                crate::notify::run_db_change_for_id(&db, &run_id, "update").await,
                crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await,
            ]),
        ))
    })?;
    let (withdrawn, changes) = changes;
    for change in changes.into_iter().flatten() {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(withdrawn)
}

pub(super) fn return_undelivered_attention(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    delivery: TurnDelivery,
) {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    let turn_id = turn_id.to_string();
    let _ = run_db(async move {
        return_undelivered_attention_in(&dbs, &run_id, &turn_id, delivery).await;
        Ok::<(), String>(())
    });
}

pub(super) async fn return_undelivered_attention_in(
    dbs: &cairn_core_base::db::DbState,
    run_id: &str,
    turn_id: &str,
    delivery: TurnDelivery,
) {
    let reverted = async {
        let db = cairn_core_base::routing::owning_db_for_run(dbs, run_id)
            .await
            .map_err(|error| error.to_string())?;
        crate::orchestrator::attention_push::revert_turn_deliveries(&db, turn_id, delivery)
            .await
            .map_err(|error| error.to_string())
    }
    .await;
    match reverted {
        Ok(0) => {}
        Ok(restored) => log::info!(
            "ordinary launch of run {run_id} ended without a process; returned {restored} push(es) from turn {turn_id} to the pending queue"
        ),
        Err(error) => log::warn!(
            "ordinary launch of run {run_id} ended without a process, and returning turn {turn_id}'s attention delivery failed ({error}); that wake will not be redelivered"
        ),
    }
}

fn transition(
    orch: &Orchestrator,
    lease: &OrdinaryLease,
    from: &str,
    to: &str,
) -> Result<(), String> {
    let db = orch.db.local.clone();
    let id = lease.request_id().to_string();
    let owner = lease.owner()?;
    let generation = lease.generation();
    let from = from.to_string();
    let to = to.to_string();
    let changed = run_db(async move {
        cairn_core_base::storage::transition_admission(
            &db,
            &id,
            &owner,
            generation,
            &from,
            &to,
            chrono::Utc::now().timestamp(),
        )
        .await
        .map_err(|e| e.to_string())
    })?;
    if changed {
        Ok(())
    } else {
        Err("ordinary admission lease was replaced".into())
    }
}

fn finish(
    orch: &Orchestrator,
    lease: &OrdinaryLease,
    state: &str,
    detail: Option<&str>,
) -> Result<bool, String> {
    let db = orch.db.local.clone();
    let key = lease.launch_key().to_string();
    let owner = lease.owner()?;
    let generation = lease.generation();
    let state = state.to_string();
    let detail = detail.map(str::to_string);
    run_db(async move {
        cairn_core_base::storage::finish_admission_by_launch_key(
            &db,
            WORKSPACE,
            &key,
            &owner,
            generation,
            &state,
            detail.as_deref(),
            chrono::Utc::now().timestamp(),
        )
        .await
        .map_err(|e| e.to_string())
    })
}
