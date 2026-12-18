use super::{run_db, start_ordinary_session, PreparedJob};
use crate::models::{AgentConfig, Model, OutputSchemaInfo, TurnStartReason};
use crate::orchestrator::attention_push::TurnDelivery;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use std::sync::Arc;

use super::private_lane::WORKSPACE;

mod host_offline;
pub(super) use host_offline::launch_owed_successors;

const OWNER: &str = "ordinary-session-promoter";

/// The lease owner this boot's promoter stamps on private rows. The boot id
/// lets startup recovery tell this boot's live leases from orphans of an
/// earlier one, as the watchdog ledger's `runner_boot_id` does.
fn private_lease_owner(orch: &Orchestrator) -> String {
    format!("{OWNER}@{}", orch.boot_at)
}
const PRIVATE_LEASE_SECONDS: i64 = 300;

fn apply_prepared_identity_metadata(
    identity: &mut cairn_core_base::identity::UserIdentity,
    metadata: cairn_core_base::storage::PreparedUserIdentity,
) {
    identity.user_id = metadata.user_id;
    identity.email = metadata.email;
    identity.name = metadata.name;
}

enum OrdinaryLease {
    Private(cairn_core_base::storage::AdmissionRequest),
}

struct OrdinaryLaunchState {
    run_status: String,
    turn_awaits_launch: bool,
    project_id: String,
    session_status: String,
    current_session_id: Option<String>,
    /// The run the prepared turn is bound to now.
    turn_run_id: Option<String>,
    correction: CorrectionOwnership,
}

use cairn_db::storage::message_replacements::CorrectionOwnership;

/// Refusal for a correction's packet whose turn no longer owns the job's
/// current correction: a newer edit installed, the head moved, or the turn was
/// settled. Its prepared input never reaches a provider.
const STALE_CORRECTION_REFUSAL: &str = "prepared correction is no longer the job's current history";
/// Refusal for a correction's packet while an edit is reserved on its job.
/// The turn stays the correction's; the edit's stop, or the redrive after the
/// edit fails, decides what runs next.
const BLOCKED_CORRECTION_REFUSAL: &str = "an edit is reserved on this job";

impl OrdinaryLaunchState {
    /// Why the prepared launch of `run_id` in `session_id` must not start now.
    /// Read under the job's launch lock immediately before the provider start,
    /// so it is the final word on the packet.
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
            // A correction travels only in the packet its turn is bound to:
            // a packet left behind by an earlier withdrawal never matches a
            // turn a later launch rebound.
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

    // The process that won the race already owns capacity. Release this unused
    // generation before delivery and never install it as a pending process claim.
    // Delivery binds the turn to the already-live warm run before it sends, so
    // that run's `started_at` proves nothing about this prompt. Both happen
    // while the queue's admission of the launch stands (`claim_under_queue`).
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
    let delivered = if snapshot.origin.is_urgent() || snapshot.execution_id.is_empty() {
        Some(deliver()?)
    } else {
        crate::execution::queue::claim_under_queue(
            orch,
            &snapshot.execution_id,
            &snapshot.job_id,
            &snapshot.turn_id,
            snapshot.provider_account_id.as_deref(),
            deliver,
        )?
    };
    let Some(delivered) = delivered else {
        transition(orch, lease, "leased", "queued")?;
        drop(launch_guard);
        return Ok(false);
    };
    // A failed handoff is known here and nowhere else, so the wake is
    // returned here.
    if let Err(error) = delivered {
        return_undelivered_attention(
            orch,
            &snapshot.run_id,
            &snapshot.turn_id,
            TurnDelivery::NeverSent,
        );
        return Err(error);
    }
    // The unused cold run never had a process, so it ends `exited`, as a
    // withdrawn launch does; its own exit reason says the warm process took it.
    let db = owning;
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
    Ok(false)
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

fn backend_for(prepared: &PreparedJob) -> std::sync::Arc<dyn crate::backends::AgentBackend> {
    crate::backends::backend_for_name(Some(&backend_key_for(prepared))).into()
}

/// The provider key `backend_for` resolves: the same key the usage pool and
/// account surfaces are addressed by.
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

/// Reclaim process-owned leases lost with the prior host and restart promotion
/// from the durable queue. Snapshot reconstruction performs the same fencing as
/// a live enqueue, so recovery cannot bypass launch-state checks.
///
/// Requeued rows whose run is already terminal are withdrawn before promotion:
/// a run whose row was `active` had a process that died with the predecessor,
/// and the boot reconcile settled it, so its row must not spend a lease.
///
/// Leases this boot already took are exempt. Watchdog recovery runs earlier in
/// startup and enqueues successors that the promoter leases and starts at
/// once, and transport readiness can admit operator launches before this step
/// too; requeueing those would orphan a live process from its row and fail
/// its start with "lease was replaced".
pub(crate) async fn recover_on_startup(orch: &Orchestrator) {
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

/// Hold a prepared launch that no account can serve now, before it errors.
///
/// A cold start of a recipe node holds as a launch: release makes it placeable
/// again and its launch selects anew. A continuation (anything but a cold
/// start) holds as a resume on the turn it prepared, which the refusal leaves
/// at the head. A cold start of a job no advancement places (a direct child
/// task) has nothing to release it into, so it is refused as before.
fn hold_unserved_launch(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
    turn_id: &str,
    start_reason: &TurnStartReason,
    refusal: &cairn_models::supply::CapacityRefusal,
    resume_json: Option<&str>,
) -> Result<(), String> {
    let owning = owning_db_for_job(orch, job_id)?;
    let Some(kind) = held_launch_kind(&owning, job_id, start_reason)? else {
        return Ok(());
    };
    super::hold_refused_launch(
        &owning,
        job_id,
        kind,
        Some(run_id),
        Some(turn_id),
        refusal,
        resume_json,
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

/// The hold a refused launch of `job_id` takes: a resume on the turn it
/// prepared, or a launch hold that advancement releases. `None` for a cold
/// start of a job no advancement places, which has nothing to release it.
fn held_launch_kind(
    owning: &std::sync::Arc<cairn_core_base::storage::LocalDb>,
    job_id: &str,
    start_reason: &TurnStartReason,
) -> Result<Option<crate::orchestrator::wakes::HoldKind>, String> {
    if *start_reason != TurnStartReason::Initial {
        return Ok(Some(crate::orchestrator::wakes::HoldKind::Resume));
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
    Ok(placed.then_some(crate::orchestrator::wakes::HoldKind::Launch))
}

/// Hold a launch that runs only on a paced grant its account does not
/// uphold at the pin (`execution::pacing::confirm_pin`). It waits in the
/// queue like any unseated launch, until a seat or a fresh grant releases it.
fn confirm_paced_launch(
    orch: &Orchestrator,
    prepared: &PreparedJob,
    account_id: Option<&str>,
) -> Result<(), String> {
    let Some(execution_id) = prepared.execution_id.clone().filter(|id| !id.is_empty()) else {
        return Ok(());
    };
    let refused = run_db({
        let orch = orch.clone();
        let job_id = prepared.job_id.clone();
        let turn_id = prepared.turn_id.clone();
        let account_id = account_id.map(str::to_string);
        async move {
            Ok::<_, String>(
                crate::execution::queue::paced_delivery_fence(
                    &orch,
                    &execution_id,
                    &job_id,
                    Some(&turn_id),
                    account_id.as_deref(),
                )
                .await
                .err(),
            )
        }
    })?;
    let Some(reason) = refused else {
        return Ok(());
    };
    let owning = owning_db_for_job(orch, &prepared.job_id)?;
    if let Some(kind) = held_launch_kind(&owning, &prepared.job_id, &prepared.start_reason)? {
        let job_id = prepared.job_id.clone();
        let resume_json = prepared.resume_json.clone();
        let now = orch.services.clock.now();
        run_db(async move {
            crate::orchestrator::wakes::arm_queue_hold(&owning, &job_id, kind, resume_json, now)
                .await
                .map(|_| ())
        })?;
    }
    Err(reason)
}

/// Tell the operator that routing refused job `job_id`'s launch for a reason
/// waiting does not cure. Unlike a supply hold, nothing retries it, and the
/// refusal otherwise reaches only whoever asked for the launch (a message's
/// sender, say). The entry resolves when the job next starts a turn.
fn report_refused_launch(orch: &Orchestrator, job_id: &str, reason: &str) {
    let reported = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        let reason = reason.to_string();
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
        log::warn!("could not tell the operator job {job_id}'s launch was refused: {error}");
    }
}

pub(super) fn enqueue_or_start(
    orch: &Orchestrator,
    prepared: &mut PreparedJob,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
) -> Result<bool, String> {
    if crate::previews::runner::is_preview_runner() {
        return Err(crate::previews::runner::AGENTS_REFUSED.to_string());
    }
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
    // A stateless launch has no durable row while it can start, but one that
    // must wait for this machine's network takes the durable queue like any
    // other: its claim adds no process, so it is charged nothing, and it waits
    // there through restarts, visible as a network wait, until recovery
    // promotes its lane. Any launch held here is queued carrying its wait.
    let network_hold = if needs_network {
        orch.host_network.offline_hold()
    } else {
        None
    };
    if capability.class == crate::backends::RuntimeClass::StatelessHttp && network_hold.is_none() {
        // A stateless backend runs on no subscription account to pace.
        confirm_paced_launch(orch, prepared, None)?;
        if !orch.startup_readiness.is_ready() {
            defer_stateless_start(orch, prepared, identity_override, needs_network);
            return Ok(false);
        }
        return start_stateless_now(orch, prepared, identity_override, &mut None);
    }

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
        // A rewind is not idempotent, so it must never ride a launch intent
        // that recovery could replay; only message replacement starts one.
        crate::backends::SessionStart::Rewind { .. } => return Err(
            "a native rewind is started only by message replacement, never by ordinary admission"
                .to_string(),
        ),
    };
    let routed_provider =
        crate::credentials::RoutedProvider::for_backend(&backend.name().to_ascii_lowercase());
    let mut routed_identity = None;
    if identity_override.is_none() {
        if let Some(provider) = routed_provider {
            // Account selection is part of preparation. Besides returning the
            // in-memory credential, this writes the non-secret account id onto
            // the session so queued and restarted promotion cannot silently
            // select a different account.
            let routed = crate::orchestrator::session::resolve_routed_session_identity(
                orch,
                provider,
                &prepared.session_id,
                Some(&prepared.project_id),
                prepared.job_model.as_ref().map(Model::as_str),
                crate::orchestrator::session::snapshot_account_override(orch, &prepared.run_id)?
                    .as_deref(),
            );
            match routed {
                Ok(identity) => routed_identity = identity,
                Err(crate::orchestrator::session::RouteRefusal::NoSupply(refusal)) => {
                    hold_unserved_launch(
                        orch,
                        &prepared.job_id,
                        &prepared.run_id,
                        &prepared.turn_id,
                        &prepared.start_reason,
                        &refusal,
                        prepared.resume_json.as_deref(),
                    )?;
                    return Err(refusal.reason);
                }
                Err(refusal) => {
                    let reason = String::from(refusal);
                    report_refused_launch(orch, &prepared.job_id, &reason);
                    return Err(reason);
                }
            }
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
    // The pin is final from here: work above the seats runs only on the
    // account its paced grant was judged on, checked before the durable
    // enqueue and therefore before any provider work.
    confirm_paced_launch(orch, prepared, provider_account_id.as_deref())?;
    // Where the session runs is decided once, on the identity it was routed
    // to, and reserved as decided: a pooled launch is charged as one more
    // stream on its server, a dedicated one as its own process.
    let placement = backend.ordinary_placement(
        orch,
        identity_override.as_ref().or(routed_identity.as_ref()),
    );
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
    // The prepared turn belongs to its run from here on, so every run-scoped
    // settlement (the reaper, the boot reconcile, finalize, stop) terminalizes
    // it with the run instead of stranding a pending head that reads mid-turn.
    // Starting the turn later rebinds it to whichever run serves it.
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
                    // An operator waiting on this launch goes ahead of background
                    // work; the urgent burst bound keeps ordinary work moving.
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
    // The in-memory launch claim covers preparation and is released only now
    // that the durable admission row exists, so the stale-run reaper always
    // sees one or the other. From here the row is the claim: the reaper treats
    // a `queued`/`leased`/`starting` row as a launch in flight, and nothing is
    // held in memory while queued, so a queued request never blocks a
    // competing resume indefinitely.
    drop(prepared.launch_claim.take());
    promote_private_lane(orch, &capability.lane.0);
    Ok(false)
}

fn start_stateless_now(
    orch: &Orchestrator,
    prepared: &mut PreparedJob,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    registration: &mut Option<crate::agent_process::process::ProcessIdentity>,
) -> Result<bool, String> {
    // Cold continuation drops its launch guard before this handoff; initial
    // starts and child tasks carry no guard. Deferred starts enter here only
    // after readiness, so this lock fences every stateless provider handoff.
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
    // Stateless launches have no enqueue write to bind an initial pending turn.
    // Bind it before settlement, while the in-memory claim still covers the run.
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
        // Recomputing may launch a successor: neither the old launch claim nor
        // this non-reentrant mutex may survive into it.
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
    let started = super::start_ordinary_session_now(orch, prepared, identity_override);
    *registration = orch
        .process_state
        .capture_process_identity(&prepared.run_id);
    started?;
    super::start_prepared_turn_and_publish(
        orch,
        &prepared.turn_id,
        &prepared.run_id,
        registration.as_ref().ok_or_else(|| {
            "stateless process disappeared before prepared turn attachment".to_string()
        })?,
    )?;
    // The spawned process holds the prompt, plan-freshness evidence included.
    super::stale_plan::confirm_delivered(orch, &prepared.turn_id, &prepared.run_id);
    Ok(true)
}

/// Start a stateless launch once startup recovery is ready.
///
/// This class deliberately has no durable admission row, so nothing durable
/// can hold it. It waits in the background instead, keeping the in-memory
/// launch claim (which is what keeps the stale-run reaper off this class) until
/// its start returns. The caller reads `started=false` and hands the launch's
/// attention delivery over, exactly as for a queued launch, so every exit here
/// that ends without a process returns that delivery.
///
/// Readiness follows the reconciliation of this machine's route, which a
/// launch deferred before it could not see. One that `needs_network` and
/// finds the machine confirmed offline once released re-enters admission,
/// which queues it durably for the network instead of starting it.
fn defer_stateless_start(
    orch: &Orchestrator,
    prepared: &mut PreparedJob,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    needs_network: bool,
) {
    let claim = prepared
        .launch_claim
        .take()
        .unwrap_or_else(|| orch.claim_job_launch(&prepared.job_id, &prepared.run_id));
    let mut deferred = PreparedJob {
        launch_branch: prepared.launch_branch.clone(),
        resume_json: prepared.resume_json.clone(),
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
        // The locked handoff revalidates durable session, run and turn facts;
        // missing or unreadable facts never permit a provider prompt.
        let mut registration = None;
        if let Err(error) =
            start_stateless_now(&orch, &mut deferred, identity_override, &mut registration)
        {
            log::warn!("deferred stateless launch of run {run_id} failed to start: {error}");
            if let Some(identity) = registration.as_ref() {
                orch.process_state.stop_failed_launch(identity, &turn_id);
            }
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
        // Dropping `deferred` releases its launch claim, now that the process
        // registered or the start failed.
    });
}

/// Schedule a promotion pass for `lane` in the background. Callers include
/// process-teardown callbacks on plain OS threads, so scheduling never depends
/// on the caller having a runtime, and a pass that fails is the sweep's to
/// retry: nothing the caller holds would change that outcome.
pub(crate) fn promote_private_lane(orch: &Orchestrator, lane: &str) {
    let promoter = orch.clone();
    let lane = lane.to_string();
    orch.spawn_blocking_detached(move || {
        if let Err(error) = promote_private_lane_blocking(&promoter, &lane) {
            log::warn!("ordinary admission lane {lane} stopped promoting: {error}");
        }
    });
}

/// Lease every queued launch the lane can admit right now. Each pass measures
/// the budget afresh (see `private_lane`), records the decision for the
/// surfaces that display it, and when the head is blocked with nothing mid-spawn
/// asks the warm GC for room on its behalf. Inside the boot horizon it also
/// leases against the boot ramp's warm-up window.
///
/// One pass per lane runs at a time (see `private_lane`'s "One pass per
/// lane, and starts beside it"). A call that finds one running returns at
/// once, and that pass drains once more on its behalf. The pass covers claims
/// only: each leased launch starts on a thread of its own, which promotes the
/// lane again once the start settles.
pub(super) fn promote_private_lane_blocking(orch: &Orchestrator, lane: &str) -> Result<(), String> {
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
    loop {
        // Every caller wrote its admission row before reaching here, so a pass
        // that reads not-ready leaves the row for the drain that follows
        // readiness (`Orchestrator::mark_startup_recovery_ready`).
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
        // While the ramp is on, the window read, the lease it decides, and the
        // warming registration below are one critical section across passes.
        // Nothing else runs under it: not an eviction, and not the start.
        let ramp_admission = super::private_lane::boot_ramp_active(orch)
            .then(|| orch.private_lanes.lock_ramp_admission());
        let spawn_window = super::private_lane::boot_ramp_window(orch);
        let budget = super::private_lane::private_lane_budget(orch);
        // Concurrent starts stand on a memory measurement that charges each
        // one. Without it the lane starts one launch at a time: a failed
        // measurement keeps the bound it would have applied, because forty CLI
        // starts at once on this host is the convoy the boot ramp answers.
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
        let room = cairn_core_base::storage::SharedServerRoom::new(orch.codex_pool.joinable_keys());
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
                // Ephemeral calls yield to queued sessions, so a drained queue
                // is when a call held back for one may admit.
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
                // A blocked head leases nothing and registers no warming
                // spawn, so nothing below belongs to the ramp's section.
                drop(ramp_admission);
                // A ramp hold waits for a warming spawn to speak. Evicting a warm
                // process frees memory, not a warm-up slot, and the release that
                // frees one promotes again.
                if matches!(
                    shortfall,
                    cairn_core_base::storage::LaneShortfall::Ramp { .. }
                ) {
                    super::private_lane::note_ramp_hold(orch, &head_request_id);
                    return Ok(());
                }
                // Only launches waiting for the network are queued: nothing is
                // evicted for them, and calls that yield to queued sessions
                // need not yield to these. Recovery promotes the lane again.
                if matches!(
                    shortfall,
                    cairn_core_base::storage::LaneShortfall::HostOffline { .. }
                ) {
                    super::calls::promote_queued_call_lanes(orch);
                    return Ok(());
                }
                // A spawn in flight is about to change what the probe reads, and
                // its start promotes the lane again when it settles; evicting now
                // would decide against a measurement that is already stale.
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
        // A launch admitted onto a shared server takes its slot here, inside
        // the pass, and its claim names that server before the next lease is
        // decided: one joining a running server adds no process, and only
        // one that starts a new shard is charged one.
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
        // Continue until the capacity-aware repository declines another lease.
        // The start just spawned is charged to this lease through its
        // `leased`/`starting` row, so the next lease decides against it.
    }
}

enum SharedSlot {
    NotPooled,
    Pinned(crate::backends::codex::pool::SlotTicket),
    Replaced,
    Requeued,
}

/// Take the slot a leased launch admitted onto a shared server starts on, and
/// pin its claim (row and prepared launch) to that server.
fn pin_shared_slot(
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
    let slot = orch.codex_pool.reserve_slot(&key);
    if slot.new_shard() && room.admits(&key) {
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

/// Whether a leased launch would now start somewhere other than where it was
/// admitted: pooled against dedicated, another pool key (account, release,
/// home or attachment), or a slot on a server that is gone or retiring. A
/// pooled claim that reached its start without a slot counts as changed too.
fn admission_drifted(
    lease: &cairn_core_base::storage::AdmissionRequest,
    slot: Option<&crate::backends::codex::pool::SlotTicket>,
    now: &crate::backends::OrdinaryPlacement,
) -> bool {
    let admitted = lease
        .resource_claim
        .server_instance_key
        .as_deref()
        .map(|key| crate::backends::codex::pool::split_concrete_key(key).0);
    if admitted != now.server_instance_key.as_deref() {
        return true;
    }
    match (admitted, slot) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(_), Some(slot)) => slot.is_stale(),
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

/// Send a leased launch back to the queue in its place, re-admitted to
/// `placement`: `Ok(false)`, nothing started and nothing failed.
fn readmit(
    orch: &Orchestrator,
    lease: &cairn_core_base::storage::AdmissionRequest,
    admitted: &cairn_core_base::storage::PreparedRuntimeCapability,
    backend_name: &str,
    placement: crate::backends::OrdinaryPlacement,
    launch_guard: std::sync::MutexGuard<'_, ()>,
) -> Result<bool, String> {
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
) -> Result<Option<(Option<String>, cairn_core_base::identity::UserIdentity)>, String> {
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

/// `leased` or `starting` rows on the private `lane`: starts in flight there.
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

/// Start a leased launch on a thread of its own, off the lane's single-flight
/// pass, then promote the lane again. That pass is what admits the next launch
/// when this start fails, hands its lease back to the queue, or settles with a
/// blocked head behind it whose eviction was skipped while it was in flight.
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
            // start_leased has already closed this generation and failed its
            // job; the next queued launch still deserves the freed slot.
            log::warn!("ordinary admission {request_id} failed to start: {error}");
        }
        if let Err(error) = promote_private_lane_blocking(&orch, &lane) {
            log::warn!("ordinary admission lane {lane} stopped promoting: {error}");
        }
        // Counted until the pass above has entered, so a test waiting for
        // the lane to settle never sees the gap between the two.
        drop(in_flight);
    });
}

/// [`start_leased_on`] for a test outside this module.
#[cfg(test)]
pub(crate) fn start_leased_for_test(
    orch: &Orchestrator,
    lease: cairn_core_base::storage::AdmissionRequest,
    snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
    slot: Option<crate::backends::codex::pool::SlotTicket>,
) -> Result<bool, String> {
    start_leased_on(orch, OrdinaryLease::Private(lease), snapshot, slot)
}

#[cfg(test)]
fn start_leased(
    orch: &Orchestrator,
    lease: OrdinaryLease,
    snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
) -> Result<bool, String> {
    start_leased_on(orch, lease, snapshot, None)
}

/// [`start_leased`], with the shared-server slot the lease's pass pinned it
/// to, if any.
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
    // The exact launch, which a successor replays if this start is cut off by
    // this machine's outage.
    let replay = snapshot.clone();
    let mut registration = None;
    let mut delivery = TurnDelivery::Unknown;
    orch.start_attempts.open(&run_id);
    let result = start_leased_inner(
        orch,
        &lease,
        snapshot,
        slot,
        &mut registration,
        &mut delivery,
    );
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
        // A process that registered got past its handshake, so only a start
        // whose process never did can have been cut off by an outage.
        let outage = (!newer_turn && registration.is_none())
            .then(|| {
                attempt
                    .as_ref()
                    .and_then(|attempt| host_offline::attributable_outage(orch, attempt))
            })
            .flatten();
        // A start the outage may take keeps its lease until the transition
        // answers, so the lease is journalled for what actually happened and
        // covers the run while the transition writes.
        if !newer_turn && outage.is_none() {
            // Journal only the lease this launch held. Never take a claim from
            // the current run-id pointer: it may belong to a replacement.
            let state = if registration.is_some() {
                "released"
            } else {
                "failed"
            };
            if let Err(finish_error) = finish(orch, &lease, state, Some(error)) {
                return Err(format!(
                    "{error}; additionally failed to terminalize admission lease: {finish_error}"
                ));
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
                log::warn!("ordinary admission {run_id} lease was not journalled after its outage: {finish_error}");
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
            delivery,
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

/// Record a refused launch and its transcript error as one owning-database write.
pub(super) async fn fail_launch_turn(
    conn: &cairn_db::storage::TrackedConnection,
    event: &crate::transcripts::stream_store::EventInsert,
    reason: &str,
    cold_start: bool,
    now: i64,
) -> cairn_core_base::storage::DbResult<bool> {
    let turn_id = event
        .turn_id
        .as_deref()
        .expect("launch failure has an exact turn");
    let changed = conn
        .execute(
            "UPDATE turns SET state='failed', failure_reason=?1, ended_at=?2, updated_at=?2
         WHERE id=?3 AND run_id=?4 AND session_id=?5 AND
           (state='running' OR (?6 AND
             (state='pending' OR (state='cancelled' AND end_reason='launch_refused'))))",
            cairn_db::turso::params![
                reason,
                now,
                turn_id,
                event.run_id.as_str(),
                event.session_id.as_deref(),
                cold_start,
            ],
        )
        .await?;
    if changed == 0 {
        return Ok(false);
    }

    use cairn_db::stored_status::notifications as stored;
    let _ = stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator).await?;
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

/// Fail a launch whose start failed after its source was told admission owns
/// it. Enqueue (or deferral) already returned success to the launch source, so
/// nothing upstream will see this error: return the turn's attention delivery
/// and terminalize the run and job exactly as a direct start failure would, or
/// the job stays `running` forever.
///
/// A launch an active hold now owns (the run queue's, or supply's) is not
/// failed: its start is recorded as held, as
/// [`crate::orchestrator::wakes::settle_supply_held_start`] records it, and no
/// transcript error is written.
#[allow(clippy::too_many_arguments)]
fn terminalize_failed_start(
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
    return_undelivered_attention(orch, run_id, turn_id, delivery);
    // Process cleanup already removed our registration. Any remaining handle
    // belongs to a replacement or a successor and owns the shared run row.
    let preserve_run = orch.process_state.has_process(run_id) != Some(false);
    let event = crate::orchestrator::session::turn_error_event(
        run_id,
        Some(session_id),
        Some(turn_id.to_string()),
        error,
    );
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
        let error = error.to_string();
        let turn_id = turn_id.to_string();
        let run_id = run_id.to_string();
        let job_id = job_id.to_string();
        run_db(async move {
            let now = chrono::Utc::now().timestamp();
            let held = !preserve_run
                && crate::orchestrator::wakes::restore_provider_hold_after_admission_failure(
                    &owning, &turn_id, now, &error,
                ).await?;
            let published_turn_id = turn_id.clone();
            let recorded = owning.write(move |conn| {
                let error = error.clone();
                let turn_id = turn_id.clone();
                let run_id = run_id.clone();
                let job_id = job_id.clone();
                let event = event.clone();
                Box::pin(async move {
                    // The refusal armed a hold that owns the job now: record
                    // the start as held rather than as a failure.
                    let hold = if preserve_run || held {
                        None
                    } else {
                        crate::orchestrator::wakes::active_supply_hold_conn(conn, &job_id).await?
                    };
                    if let Some(hold) = hold {
                        crate::orchestrator::wakes::record_supply_held_start_conn(
                            conn,
                            &job_id,
                            Some(crate::orchestrator::wakes::RefusedLaunch {
                                run_id: &run_id,
                                turn_id: &turn_id,
                            }),
                            &hold.id,
                            &error,
                            now,
                        ).await?;
                        return Ok(false);
                    }
                    let recorded = !held && fail_launch_turn(conn, &event, &error, true, now).await?;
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
    // Keep the deferred launch protected from reaping until its attention and
    // durable lifecycle are settled. Release under the mutex before a successor
    // can acquire launch authority, and before callbacks can launch one.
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
        }
    }
}

fn start_leased_inner(
    orch: &Orchestrator,
    lease: &OrdinaryLease,
    mut snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
    slot: Option<crate::backends::codex::pool::SlotTicket>,
    registration: &mut Option<crate::agent_process::process::ProcessIdentity>,
    delivery: &mut TurnDelivery,
) -> Result<bool, String> {
    let launch_lock = orch.job_launch_lock(&snapshot.job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !snapshot.origin.is_urgent() && !snapshot.execution_id.is_empty() {
        let blocked = cairn_core_base::storage::run_db_blocking(|| async {
            let (_queue, boundary) =
                crate::execution::queue::displacement_boundary(orch, &snapshot.execution_id)
                    .await?;
            // A paced launch is judged again here, under the same lock: it
            // may have waited in this lane while its account's reading aged
            // or the operator turned pacing off.
            let unpaced = boundary.is_none()
                && crate::execution::pacing::fence(
                    orch,
                    &snapshot.execution_id,
                    &snapshot.job_id,
                    Some(&snapshot.turn_id),
                    snapshot.provider_account_id.as_deref(),
                )
                .await
                .is_err();
            if boundary.is_some() || unpaced {
                transition(orch, lease, "leased", "queued")?;
                return Ok(true);
            }
            Ok(false)
        })?;
        if blocked {
            return Ok(false);
        }
    }
    if let Some(warm_run_id) = orch
        .process_state
        .find_warm_by_session(&snapshot.session_id)
    {
        return resume_warm_race(orch, lease, &snapshot, &warm_run_id, launch_guard);
    }
    // A same-session handle that is starting, serving a turn, or awaiting the
    // host is not reusable. In particular, never overwrite its occupancy and
    // write a second prompt to its stdin. That process serves the returned
    // attention at its next turn boundary, and the cut-turn resume retries the
    // launch within its bound. A handle whose own run already ended serves
    // nothing and never reaches a boundary, so it is reaped and the launch goes
    // on.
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
    // A claim on this same run is the enqueuer's own preparation claim, which it
    // holds until the admission row is durable and drops right after: a promoter
    // that leased the row in between is continuing that launch, not competing
    // with it. Only a claim on another run is a competing launch.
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
    // The last boundary before the spawn: a lease granted on a healthy reading
    // can arrive here after the fresh-pipe floor engaged. The row goes back to
    // `queued` under its own generation, the prepared launch stays as it was,
    // and the next pass records the shortfall and holds it.
    let OrdinaryLease::Private(private) = lease;
    // The same boundary for this machine's route, for every launch that needs
    // it, whether it spawns a process or rides a shared server: the lease may
    // predate the outage. The row returns to `queued` carrying its wait, in
    // one write fenced by this generation; nothing is charged to the launch.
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
    let prompt = snapshot.prompt.clone();
    let session_start = session_start_of(snapshot.session_start);
    let agent_config: Option<AgentConfig> = serde_json::from_value(snapshot.agent_config)
        .map_err(|e| format!("restore ordinary agent config: {e}"))?;
    let output: Option<OutputSchemaInfo> = snapshot
        .output_schema
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| format!("restore ordinary output schema: {e}"))?;
    let model = (!snapshot.model.is_empty()).then(|| Model::new(snapshot.model));
    let backend_name = crate::backends::effective_backend_name(
        agent_config
            .as_ref()
            .and_then(|config| config.selection.as_ref()),
        model.as_ref().map(Model::as_str),
    )
    .unwrap_or_else(|| "claude".into());
    let routed_provider =
        crate::credentials::RoutedProvider::for_backend(&backend_name.to_ascii_lowercase());
    let mut identity_override = match (snapshot.provider_account_id.clone(), routed_provider) {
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
                    hold_unserved_launch(
                        orch,
                        &snapshot.job_id,
                        &snapshot.run_id,
                        &snapshot.turn_id,
                        &snapshot.reason,
                        &refusal,
                        snapshot.resume_json.as_deref(),
                    )?;
                }
                return Err(text);
            }
        }
        (Some(account_id), None) => {
            return Err(format!(
                "prepared ordinary launch account {account_id} has no routed provider for {backend_name}"
            ));
        }
        (None, _) => None,
    };
    if let Some(metadata) = snapshot.identity_override {
        let identity = identity_override.get_or_insert_with(|| {
            orch.resolve_identity_for_project(Some(&project_id), None)
                .unwrap_or_else(|| cairn_core_base::identity::UserIdentity {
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
    // The last check before anything is claimed or spawned: where the launch
    // would start now, decided from the identity it resolved to, must be
    // exactly what it was admitted to, on a server that still takes it. Any
    // difference sends it back to the queue in its place, re-admitted as it
    // now stands; nothing starts outside what admission reserved.
    if let Some(placement) = crate::backends::backend_for_name(Some(&backend_name))
        .ordinary_placement(orch, identity_override.as_ref())
    {
        if admission_drifted(private, slot.as_ref(), &placement) {
            drop(slot);
            return readmit(
                orch,
                private,
                &snapshot.runtime_capability,
                &backend_name,
                placement,
                launch_guard,
            );
        }
    }
    // The claim itself, while the queue's admission of the launch stands: a
    // park, lost seat or revoked grant that landed since the checks above
    // returns the row to `queued` with nothing claimed.
    let claim = || transition(orch, lease, "leased", "starting");
    let claimed = if snapshot.origin.is_urgent() || snapshot.execution_id.is_empty() {
        Some(claim()?)
    } else {
        crate::execution::queue::claim_under_queue(
            orch,
            &snapshot.execution_id,
            &snapshot.job_id,
            &snapshot.turn_id,
            snapshot.provider_account_id.as_deref(),
            claim,
        )?
    };
    if claimed.is_none() {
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
    // Renew the lease from here, before the backend call: a launch can wait
    // there for minutes (a managed CLI's first install), and its lease must
    // outlive that wait. Renewal stops once the admission claim prepared above
    // is no longer current.
    let OrdinaryLease::Private(request) = lease;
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
    // The backend takes the slot for the thread it opens; whatever it leaves
    // is given back when this guard drops, on every exit.
    let _admitted_slot = slot.map(|slot| orch.codex_pool.admit(&snapshot.run_id, slot));
    let result = start_ordinary_session(
        orch,
        &snapshot.run_id,
        &prompt,
        session_start,
        model,
        agent_config.as_ref(),
        output.as_ref(),
        Some(&snapshot.execution_id),
        identity_override,
        super::lifecycle::prepared_launch_author(snapshot.origin, snapshot.resume_json.as_deref()),
        snapshot.launch_branch.as_ref(),
    );
    *registration = orch
        .process_state
        .capture_admitted_process_identity(&snapshot.run_id, &admission_claim);
    drop(claim);
    match result {
        Ok(()) => {
            let mut pending_turn = super::lifecycle::PendingLaunchTurnGuard::for_turn(
                orch,
                owning.clone(),
                &snapshot.turn_id,
            );
            *delivery = TurnDelivery::NeverSent;
            super::start_prepared_turn_and_publish(
                orch,
                &snapshot.turn_id,
                &snapshot.run_id,
                registration.as_ref().ok_or_else(|| {
                    "admitted process disappeared before prepared turn attachment".to_string()
                })?,
            )?;
            pending_turn.adopted();
            *delivery = TurnDelivery::Unknown;
            // The spawned process holds the prompt, plan-freshness evidence
            // included.
            super::stale_plan::confirm_delivered(orch, &snapshot.turn_id, &snapshot.run_id);
            crate::orchestrator::lifecycle::notify_watchdog_successor_started(
                owning,
                &snapshot.run_id,
                &snapshot.turn_id,
            );
            transition(orch, lease, "starting", "active")?;
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

/// Return a leased launch to the queue because this machine lost its route
/// after the lease: `Ok(false)`, nothing started, nothing failed. The caller's
/// warming slot is released as for any start that did not happen.
///
/// Recovery promotes every lane once. If it fired while this write was in
/// flight, its pass found this row still leased and passed it by, so the
/// route is read once more after the write: recovered means promote here,
/// still offline means leave the row for recovery, with no pass of its own
/// that could requeue it again.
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

/// Exit reason for the run of a leased launch the promoter withdrew before any
/// process existed for it, because something else already owns the session's
/// launch: its live process, a competing launch, or whoever settled its turn.
const LAUNCH_SUPERSEDED_EXIT_REASON: &str = "launch_superseded";

/// End a leased launch the promoter will not start, before any process existed
/// for it, and return `Ok(false)` (nothing started).
///
/// The leased admission row is the run's only launch cover, so the run and the
/// pending turn it was created to serve are settled first, while the lease
/// still stands and the job's launch lock is held: there is no instant in which
/// the stale-run reaper could find the run uncovered and invent a crash for it.
/// Only then does the lease close, in this generation's one terminal write.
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
    finish(orch, lease, "cancelled", Some(detail))?;
    // Re-deriving the job may launch it again, and the launch lock is not
    // reentrant.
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

/// Reap `occupant` when its run row has already ended, returning whether it is
/// gone. A stale occupant ([`occupant_is_stale`]) is not serving a turn of
/// this session, so deferring to it would refuse every launch until the
/// runner next shut down (cairn/9126). Teardown is the ordinary
/// release-and-stop, which also releases any admission claim it still holds.
fn reap_stale_occupant(orch: &Orchestrator, occupant: &str) -> bool {
    if !occupant_is_stale(orch, occupant) {
        return false;
    }
    log::warn!(
        "reaping same-session process {}: it owns no live turn",
        &occupant[..occupant.len().min(8)]
    );
    crate::orchestrator::lifecycle::release_and_stop_process(orch, occupant);
    orch.process_state.get_occupancy(occupant).is_none()
}

/// Whether a registered process owns no live turn of its session, read from
/// its own rows rather than from the launch asking: its run row has ended, or
/// the turn it is registered as serving has ended (complete, failed,
/// cancelled, interrupted). A process starting before its first turn, one
/// awaiting its host on a yielded turn, and one whose rows cannot be read are
/// not stale.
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

/// What withdrawing a run that never reached a process settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Withdrawn {
    /// The run was no longer `starting`: whoever ended it owns its turn too.
    NotOurs,
    /// The run exited and the turn it would have started was cancelled.
    Settled,
    /// The run exited, but its turn is an installed message replacement's
    /// successor and stays pending, unbound, for a later launch to deliver the
    /// correction. `first` is whether the withdrawn run was the one
    /// installation pre-allocated.
    ReplacementKept { first: bool },
}

/// Launch an installed replacement's kept turn again, through the ordinary
/// replacement funnel, when admission withdrew the run installation
/// pre-allocated for it. Only that first withdrawal relaunches: a relaunch's own
/// run being withdrawn too leaves the turn pending for the job's next launch or
/// the boot relaunch of installed turns, so a refusal that persists cannot
/// loop. The relaunch cannot adopt the exited run, so it starts on a new run
/// from the recorded safe prefix, never a native continuation.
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

/// Settle a still-`starting` run whose launch is being withdrawn before it
/// reached a process, with the pending turn bound to it. A run no longer
/// `starting` was settled by whoever ended it, and its turn is theirs too.
///
/// Nothing failed, so the run ends `exited` rather than `crashed`, and the turn
/// `cancelled` as `launch_refused` rather than `failed`: the job projection
/// reads a cancelled turn as resumable, never as failed work, so the job rests
/// on whatever the session's live process does next.
///
/// A turn that owns the job's current correction, or still owns it behind a
/// reserved edit ([`CorrectionOwnership`]), is the one exception. Its corrected
/// message is already the visible history and reaches the agent only through
/// that pending turn, so cancelling it would lose the correction for good. It
/// is unbound from the exited run and kept pending instead. A stale
/// correction's turn is cancelled like any other, so its packet can never be
/// delivered by a later ordinary launch. A cancelled turn keeps `reason` as its
/// `failure_reason`, so the refusal is read off the turn.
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
                        // A withdrawn launch of a native replacement's prepared
                        // run fails its one native start: the next start of the
                        // corrected turn begins from the recorded safe prefix.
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
                                // Bound to another launch, which owns it.
                                return Ok(Withdrawn::Settled);
                            }
                            // Only a current installed successor withdrawn from
                            // the run installation pre-allocated relaunches;
                            // a blocked turn waits for its edit to settle.
                            let first = ownership == CorrectionOwnership::Current
                                && journal::installed_for_turn_conn(conn, &turn_id)
                                    .await?
                                    .is_some_and(|operation| {
                                        operation.new_run_id.as_deref() == Some(run_id.as_str())
                                    });
                            return Ok(Withdrawn::ReplacementKept { first });
                        }
                        let cancelled = conn.execute(
                            // Every turn the launch would have started: pending, or
                            // a retry reserved on this run (`TURN_AWAITS_LAUNCH_SQL`).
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

/// Return the attention delivery a queued launch's turn carried, because the
/// launch is ending without a process.
///
/// A queued launch's briefing stays stamped while it waits, so a concurrent
/// resume cannot drain the same pushes twice. Admission owns it from then on,
/// and every exit that ends the launch short of a process returns it here.
///
/// This never fails its caller. A revert that errors costs one wake, but if the
/// error also skipped the caller's own bookkeeping (failing the job, closing the
/// lease), the job would read as running with no process behind it.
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

/// [`return_undelivered_attention`] for a caller already inside async code.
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
) -> Result<(), String> {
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
        .map(|_| ())
        .map_err(|e| e.to_string())
    })
}

#[cfg(test)]
mod drift_tests {
    use super::admission_drifted;
    use crate::backends::OrdinaryPlacement;

    fn leased(key: Option<&str>) -> cairn_core_base::storage::AdmissionRequest {
        cairn_core_base::storage::AdmissionRequest {
            request_id: "r".into(),
            workspace_key: "w".into(),
            resource_lane: "codex-session-process".into(),
            launch_key: "ordinary:run".into(),
            resource_claim: cairn_core_base::storage::RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: key.map(str::to_string),
                logical_stream_units: 1,
                estimated_memory_bytes: None,
                requires_network: false,
            },
            urgent: false,
            enqueue_seq: 1,
            state: "leased".into(),
            lease_owner: None,
            lease_generation: 1,
            lease_expires_at: None,
            failure_detail: None,
            created_at: 1,
            updated_at: 1,
        }
    }

    fn now(key: Option<&str>) -> OrdinaryPlacement {
        OrdinaryPlacement {
            server_instance_key: key.map(str::to_string),
            pool_ineligible_reason: key.is_none().then_some("no_lineage_socket"),
        }
    }

    /// A start goes ahead only on exactly what was admitted: the same class,
    /// the whole pool key (release included), and for a pooled launch a slot
    /// on a live server. Every other combination is a drift.
    #[test]
    fn only_exactly_what_was_admitted_starts() {
        let pool = std::sync::Arc::new(crate::backends::codex::pool::CodexAppServerPool::default());
        let slot = pool.reserve_slot(&"codex:a@codex-2".to_string());
        let pinned = slot.concrete_key();
        assert!(!admission_drifted(&leased(None), None, &now(None)));
        assert!(!admission_drifted(
            &leased(Some(&pinned)),
            Some(&slot),
            &now(Some("codex:a@codex-2"))
        ));
        // The release changed while it waited.
        assert!(admission_drifted(
            &leased(Some(&pinned)),
            Some(&slot),
            &now(Some("codex:a@codex-3"))
        ));
        // Pooling became impossible, or possible.
        assert!(admission_drifted(
            &leased(Some(&pinned)),
            Some(&slot),
            &now(None)
        ));
        assert!(admission_drifted(
            &leased(None),
            None,
            &now(Some("codex:a@codex-2"))
        ));
        // Admitted pooled, but the start holds no slot.
        assert!(admission_drifted(
            &leased(Some(&pinned)),
            None,
            &now(Some("codex:a@codex-2"))
        ));
        // The slot's server left lookup.
        pool.retire_versions_except("3");
        drop(pool);
        assert!(admission_drifted(
            &leased(Some(&pinned)),
            Some(&slot),
            &now(Some("codex:a@codex-2"))
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::apply_prepared_identity_metadata;
    use crate::agent_process::process::ProcessAdmissionClaim;

    #[tokio::test(flavor = "current_thread")]
    async fn queued_watchdog_successor_completes_only_after_capacity_promotes_it_once() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-queued-watchdog-successor.db").await;
        set_ceiling(&orch, 4);
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        orch.db.local.execute_script(
            "UPDATE runtime_admission_requests
                SET state='queued', lease_owner=NULL, lease_expires_at=NULL
              WHERE request_id='req';
             INSERT INTO runtime_admission_requests(
                request_id,workspace_key,resource_lane,launch_key,claim_json,priority,
                enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at
             ) VALUES(
                'blocker','private-runtime','lane','ordinary:blocker',
                '{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,
                2,'active','ordinary-session-promoter',1,9999999999,1,1
             );
             INSERT INTO runtime_admission_requests(
                request_id,workspace_key,resource_lane,launch_key,claim_json,priority,
                enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at
             ) VALUES
                ('blocker-2','private-runtime','lane','ordinary:blocker-2','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,3,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('blocker-3','private-runtime','lane','ordinary:blocker-3','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,4,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('blocker-4','private-runtime','lane','ordinary:blocker-4','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,5,'active','ordinary-session-promoter',1,9999999999,1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('predecessor-session','j','claude','open',2,1,1);
             INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at)
               VALUES('predecessor','p','i','j','predecessor-session','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('predecessor-turn','predecessor-session','predecessor','j',1,'running','initial',1,1);",
        ).await.unwrap();
        let identity = crate::runs::watchdog_ledger::WatchdogIdentity {
            run_id: "predecessor".into(),
            session_id: "predecessor-session".into(),
            provider_turn_id: "provider-turn".into(),
            generation: "generation".into(),
        };
        crate::runs::watchdog_ledger::arm_watchdog(
            &orch.db.local,
            crate::runs::watchdog_ledger::NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot".into(),
                phase: crate::runs::watchdog_ledger::WatchdogPhase::ProviderProgress,
                phase_deadline_at: 2,
                now: 1,
            },
            "provider silence".into(),
        )
        .await
        .unwrap();
        assert!(crate::runs::watchdog_ledger::claim_watchdog_recovery(
            &orch.db.local,
            &identity,
            3,
        )
        .await
        .unwrap());
        assert!(
            crate::runs::watchdog_ledger::record_pending_recovery_successor(
                &orch.db.local,
                &identity,
                3,
                "cold",
                "t",
            )
            .await
            .unwrap()
        );

        promote_and_settle(&orch);
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
        let lease = crate::runs::watchdog_ledger::get_watchdog_lease(
            &orch.db.local,
            "predecessor",
            "predecessor-session",
            "provider-turn",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            lease.state,
            crate::runs::watchdog_ledger::WatchdogLeaseState::RecoveryClaimed
        );
        assert_eq!(lease.successor_run_id.as_deref(), Some("cold"));
        assert_eq!(lease.successor_turn_id.as_deref(), Some("t"));
        assert_eq!(lease.terminal_reason, None);
        assert_eq!(
            crate::runs::watchdog_ledger::list_watchdog_lifecycle(&orch.db.local, &identity)
                .await
                .unwrap()
                .into_iter()
                .filter(|event| event.kind
                    == crate::runs::watchdog_ledger::WatchdogLifecycleKind::SuccessorStarted)
                .count(),
            0,
        );

        assert!(cairn_core_base::storage::finish_admission_by_launch_key(
            &orch.db.local,
            "private-runtime",
            "ordinary:blocker",
            "ordinary-session-promoter",
            1,
            "released",
            None,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap());
        promote_and_settle(&orch);
        promote_and_settle(&orch);

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(orch.process_state.has_process("cold"), Some(true));
        assert_eq!(
            orch.process_state.get_current_turn_id("cold").as_deref(),
            Some("t")
        );
        let lease = crate::runs::watchdog_ledger::get_watchdog_lease(
            &orch.db.local,
            "predecessor",
            "predecessor-session",
            "provider-turn",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            lease.state,
            crate::runs::watchdog_ledger::WatchdogLeaseState::Terminalized
        );
        assert_eq!(
            lease.terminal_reason.as_deref(),
            Some("provider_silence_recovery")
        );
        assert_eq!(lease.successor_run_id.as_deref(), Some("cold"));
        assert_eq!(lease.successor_turn_id.as_deref(), Some("t"));
        assert_eq!(
            crate::runs::watchdog_ledger::list_watchdog_lifecycle(&orch.db.local, &identity)
                .await
                .unwrap()
                .into_iter()
                .filter(|event| event.kind
                    == crate::runs::watchdog_ledger::WatchdogLifecycleKind::SuccessorStarted)
                .count(),
            1,
        );
    }

    use super::run_db;
    use crate::backends::{AgentBackend, SessionConfig};
    use crate::orchestrator::Orchestrator;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{RowExt, SearchIndex};
    use cairn_models::types::catalog::DiscoveredModel;
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    struct CountingBackend(Arc<std::sync::atomic::AtomicUsize>);

    impl AgentBackend for CountingBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &crate::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let run_id = config.run_id;
            orch.process_state
                .register_process(
                    run_id.clone(),
                    crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
                )
                .map_err(|error| error.to_string())?;
            orch.process_state.begin_turn(&run_id, "t");
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    /// One real Codex reader [`ProviderFirstBackend`] started, with the provider's
    /// end of its notification channel.
    struct StartedReader {
        provider: crossbeam_channel::Sender<serde_json::Value>,
        reader: std::thread::JoinHandle<()>,
        markers_before_session_start_returned: i64,
    }

    /// Starts a launch the way a Codex session does when the provider is as early
    /// as it can be: the process is registered under the launch's real identity,
    /// the real reader is running, and `turn/started` is on its channel before
    /// `start_session` returns, so before the launch persists or publishes its
    /// turn. It then gives the reader time to read that notification and records
    /// whether a marker appeared, which would mean the reader admitted the turn
    /// ahead of publication.
    struct ProviderFirstBackend(Arc<Mutex<Vec<StartedReader>>>);

    impl AgentBackend for ProviderFirstBackend {
        fn name(&self) -> &str {
            "Codex"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &crate::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            let run_id = config.run_id;
            let session_id = config.session_start.session_id().to_string();
            let db = orch.db.local.clone();
            let job_id = run_db({
                let db = db.clone();
                let run_id = run_id.clone();
                async move {
                    db.query_opt_text("SELECT job_id FROM runs WHERE id = ?1", (run_id,))
                        .await
                        .map_err(|error| error.to_string())
                }
            })?
            .ok_or("the launch's run has no job")?;
            orch.process_state
                .register_process(
                    run_id.clone(),
                    crate::agent_process::process::RunHandle::test_handle(
                        Some(&session_id),
                        Some(&job_id),
                    ),
                )
                .map_err(|error| error.to_string())?;

            let (provider, notifications) = crossbeam_channel::unbounded();
            let reader = {
                let orch = orch.clone();
                let run_id = run_id.clone();
                let db = db.clone();
                std::thread::spawn(move || {
                    crate::backends::codex::CodexBackend::reader_thread_app_server(
                        &orch,
                        &orch.services.emitter,
                        &run_id,
                        Some(session_id),
                        notifications,
                        Arc::new(
                            cairn_models::codex::app_server::AppServerClient::for_test_scripted(
                                vec![],
                                Arc::new(Mutex::new(Vec::new())),
                            ),
                        ),
                        Arc::new(Mutex::new(None)),
                        None,
                        "codex".into(),
                        db,
                        None,
                    )
                })
            };
            provider
                .send(serde_json::json!({
                    "method": "turn/started",
                    "params": {"turn": {"id": format!("provider-{run_id}")}},
                }))
                .map_err(|error| error.to_string())?;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !provider.is_empty() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
            let markers = run_db(async move {
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE run_id = ?1 AND event_type = 'system:codex_goal_turn_started'",
                    (run_id,),
                )
                .await
                .map_err(|error| error.to_string())
            })?
            .unwrap_or_default();
            self.0.lock().unwrap().push(StartedReader {
                provider,
                reader,
                markers_before_session_start_returned: markers,
            });
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    /// A launch shaped like the specimens' fresh Review nodes: a delegated
    /// `pr-review` job whose prompt opens with the `create-pr` handoff, holding a
    /// `pending` initial turn bound to its run, as enqueue leaves it.
    async fn queue_review_launch(
        orch: &Orchestrator,
        template: &cairn_core_base::storage::PreparedOrdinaryLaunch,
        n: u32,
    ) {
        let prompt = "The create-pr artifact you are reviewing follows. Review this change.";
        orch.db.local.execute_script(format!("\
            INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,agent_config_id,parent_job_id,status,current_session_id,created_at,updated_at) VALUES('j{n}','e','review{n}','i','p','Review','review{n}','pr-review','j','running','s{n}',1,1);\
            INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s{n}','j{n}','codex','open',1,1,1);\
            INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at) VALUES('r{n}','p','i','j{n}','s{n}','starting','fresh',1,1);\
            INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t{n}','s{n}','r{n}','j{n}',1,'pending','initial',1,1);\
            INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at) VALUES('ev{n}','r{n}','t{n}',1,'user:launch','{{\"eventType\":\"user:launch\",\"content\":\"{prompt}\",\"isError\":false}}',1,1);\
            INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at) VALUES('req{n}','private-runtime','lane','ordinary:r{n}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{n},'queued',NULL,0,NULL,1,1);"
        )).await.unwrap();
        let mut launch = template.clone();
        launch.request_id = format!("req{n}");
        launch.job_id = format!("j{n}");
        launch.run_id = format!("r{n}");
        launch.session_id = format!("s{n}");
        launch.turn_id = format!("t{n}");
        launch.prompt = prompt.to_string();
        launch.model = "gpt-5.6-sol".to_string();
        launch.reason = crate::models::TurnStartReason::Initial;
        launch.session_start = cairn_core_base::storage::PreparedSessionStart::New {
            session_id: format!("s{n}"),
        };
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, launch)
            .await
            .unwrap();
    }

    /// The provider's first turn on launch `n` bound to its one launch turn, once,
    /// and the launch is healthy.
    async fn assert_first_provider_turn_bound(orch: &Orchestrator, n: u32) {
        for (sql, expected) in [
            (
                format!("SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE run_id='r{n}' AND event_type='system:codex_goal_turn_started'"),
                "1".to_string(),
            ),
            (
                format!("SELECT turn_id FROM events WHERE run_id='r{n}' AND event_type='system:codex_goal_turn_started'"),
                format!("t{n}"),
            ),
            (
                format!("SELECT json_extract(data,'$.raw.providerTurnId') FROM events WHERE run_id='r{n}' AND event_type='system:codex_goal_turn_started'"),
                format!("provider-r{n}"),
            ),
            (format!("SELECT state FROM turns WHERE id='t{n}'"), "running".to_string()),
            (format!("SELECT run_id FROM turns WHERE id='t{n}'"), format!("r{n}")),
            (
                format!("SELECT CAST(COUNT(*) AS TEXT) FROM turns WHERE job_id='j{n}'"),
                "1".to_string(),
            ),
            (format!("SELECT current_turn_id FROM jobs WHERE id='j{n}'"), format!("t{n}")),
            (format!("SELECT COALESCE(exit_reason,'none') FROM runs WHERE id='r{n}'"), "none".to_string()),
            (
                format!("SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE run_id='r{n}' AND event_type='system:error'"),
                "0".to_string(),
            ),
        ] {
            assert_eq!(text(orch, &sql).await, expected, "{sql}");
        }
    }

    /// The provider's `turn/started` can arrive before `start_session` returns.
    /// Driving two launches in a row through one orchestrator keeps process state
    /// left by the first from passing for the second.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_providers_first_turn_binds_to_the_launch_turn_on_consecutive_fresh_launches() {
        let (orch, _, template) = lifecycle_fixture("ordinary-codex-provider-first.db").await;
        set_ceiling(&orch, 4);
        let readers = Arc::new(Mutex::new(Vec::new()));
        let started = readers.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(ProviderFirstBackend(started.clone())),
        );
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();

        for n in [2, 3] {
            queue_review_launch(&orch, &template, n).await;
            promote_until_started(&orch, &format!("r{n}")).await;
            let StartedReader {
                provider,
                reader,
                markers_before_session_start_returned,
            } = readers
                .lock()
                .unwrap()
                .pop()
                .expect("the launch started its reader");
            assert_eq!(
                markers_before_session_start_returned, 0,
                "launch {n}: the reader must not admit the turn before it is published"
            );
            drop(provider);
            reader.join().unwrap();
            assert_first_provider_turn_bound(&orch, n).await;
        }
        assert_first_provider_turn_bound(&orch, 2).await;
    }

    /// Registers its process (moving the admission claim onto the live handle)
    /// and then fails, as a backend does when opening its first turn fails.
    struct RegisterThenFailBackend {
        reason: &'static str,
        receipt_reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl AgentBackend for RegisterThenFailBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &crate::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            orch.process_state
                .register_process(
                    config.run_id.clone(),
                    crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
                )
                .map_err(|error| error.to_string())?;
            orch.start_attempts.delivering_input(&config.run_id);
            use cairn_models::interface::session::SessionControl as _;
            let mut control = super::super::lifecycle::testing::RefusingControl {
                open_error: self.reason,
                next_send_error: None,
                delivered: Arc::default(),
                receipt_reads: self.receipt_reads.clone(),
            };
            control.open_turn(&config.message_content, config.opening_author)?;
            let _ = control.delivery_receipt();
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    struct OnPreparedTurnPublication {
        callback: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        launch_lock: Arc<Mutex<()>>,
        injected: Arc<std::sync::atomic::AtomicBool>,
        diagnostics: Arc<std::sync::atomic::AtomicUsize>,
        projections: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl cairn_core_base::services::EventEmitter for OnPreparedTurnPublication {
        fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
            if event == "db-change" && payload["table"] == "turns" && payload["turnId"] == "t" {
                let callback = self.callback.lock().unwrap().take();
                if let Some(callback) = callback {
                    callback();
                }
            }
            if event == "db-change" && self.injected.load(std::sync::atomic::Ordering::SeqCst) {
                let counter = match payload["table"].as_str() {
                    Some("events") => Some(&self.diagnostics),
                    Some("jobs") => Some(&self.projections),
                    _ => None,
                };
                if let Some(counter) = counter {
                    assert!(
                        self.launch_lock.try_lock().is_ok(),
                        "failure publication retained launch authority: {payload}"
                    );
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            }
            Ok(())
        }

        fn emit_empty(&self, event: &str) -> Result<(), String> {
            self.emit(event, serde_json::Value::Null)
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn post_registration_start_failure_stops_the_process_and_releases_its_claim_once() {
        let (orch, request, snapshot) =
            lifecycle_fixture("ordinary-post-registration-failure.db").await;
        let reason = "open turn failed after registration";
        let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::orchestrator::session::install_test_session_backend(Box::new(
            RegisterThenFailBackend {
                reason,
                receipt_reads: receipt_reads.clone(),
            },
        ));

        let error = super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
            .unwrap_err();
        assert_eq!(error, reason);
        super::super::lifecycle::testing::assert_exact_delivery_refusal(&orch, "cold", "t", reason)
            .await;
        assert_eq!(started(&receipt_reads), 0);

        assert!(
            orch.process_state.find_process_by_session("s").is_none(),
            "a dedicated process must not outlive the release of its claim"
        );
        assert!(orch.process_state.admission_claim("cold").is_none());
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.state, "released");
        assert_eq!(request.lease_generation, 1);
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
            "crashed"
        );
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t'").await,
            "failed"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM turns WHERE job_id='j'"
            )
            .await,
            "1"
        );

        for (replacement, provider_hold) in [(false, false), (true, false), (false, true)] {
            let (mut orch, request, snapshot) = lifecycle_fixture(&format!(
                "ordinary-cold-attach-replacement-{replacement}-hold-{provider_hold}.db"
            ))
            .await;
            if provider_hold {
                // Execution-backed projections require a readable recipe. Keep
                // this fixture's unrelated launch cases snapshot-free.
                let execution_snapshot = serde_json::json!({
                    "recipe": {
                        "id": "r", "name": "R", "description": null, "trigger": "manual",
                        "nodes": [
                            {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}}
                        ],
                        "edges": []
                    },
                    "agents": {}, "skills": {},
                    "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
                    "delegatedPackets": [], "createdAt": 1
                }).to_string();
                orch.db
                    .local
                    .execute(
                        "UPDATE executions SET snapshot=?1 WHERE id='e'",
                        [execution_snapshot],
                    )
                    .await
                    .unwrap();
                orch.db.local.execute_script(
                    "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,yield_reason,created_at,updated_at)
                       VALUES('held','s','cold','j',0,'yielded','initial','provider_limit',0,0);
                     UPDATE turns SET start_reason='wait_resolved',predecessor_id='held' WHERE id='t';
                     UPDATE jobs SET current_turn_id='t' WHERE id='j';
                     INSERT INTO provider_limit_holds(id,job_id,run_id,turn_id,backend,boundary_source,kind,state,created_at,updated_at)
                       VALUES('hold','j','cold','held','claude','result_text','yield','resolved',1,1);",
                ).await.unwrap();
            }
            brief(&orch, "cold", "t", "j").await;
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let injected = fired.clone();
            let callback_orch = orch.clone();
            let diagnostics = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let projections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            orch.services = Arc::new(TestServicesBuilder::new().with_emitter(
                OnPreparedTurnPublication {
                    launch_lock: orch.job_launch_lock("j"),
                    injected: fired.clone(),
                    diagnostics: diagnostics.clone(),
                    projections: projections.clone(),
                    callback: Mutex::new(Some(Box::new(move || {
                    // Publication is between the durable start and the atomic
                    // attachment, after the launch captured its registration.
                    let db = callback_orch.db.local.clone();
                    assert_eq!(run_db(async move {
                        db.query_opt_text("SELECT state FROM turns WHERE id='t'", ())
                            .await.map_err(|error| error.to_string())
                    }).unwrap().as_deref(), Some("running"));
                    if provider_hold {
                        // Force an observable projection edge at rollback:
                        // the restored yielded head must repair this stale cache.
                        let db = callback_orch.db.local.clone();
                        run_db(async move {
                            db.execute("UPDATE jobs SET status='idle' WHERE id='j'", ())
                                .await.map_err(|error| error.to_string())
                        }).unwrap();
                    }
                    injected.store(true, std::sync::atomic::Ordering::SeqCst);
                    callback_orch.process_state.stop_and_remove("cold");
                    if replacement {
                        let db = callback_orch.db.local.clone();
                        run_db(async move {
                            db.execute_script(
                                "UPDATE runs SET status='live',error_message=NULL,exit_reason=NULL WHERE id='cold';
                                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
                                   VALUES('successor','s','cold','j',2,'t','running','follow_up',2,2);
                                 UPDATE runtime_admission_requests SET state='active',lease_owner='replacement',lease_generation=2 WHERE request_id='req';",
                            ).await.map_err(|error| error.to_string())
                        }).unwrap();
                        callback_orch.process_state.prepare_admission_claim(
                            "cold".into(),
                            ProcessAdmissionClaim {
                                request_id: "req".into(),
                                workspace_key: "private-runtime".into(),
                                launch_key: "ordinary:cold".into(),
                                owner: "replacement".into(),
                                generation: 2,
                            },
                        );
                        callback_orch.process_state.register_process(
                            "cold".into(),
                            crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
                        ).unwrap();
                        callback_orch.process_state.begin_turn("cold", "successor");
                    }
                    }))),
                }
            ).build());
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
                starts.clone(),
            )));
            super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
                .unwrap_err();
            assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert!(delivery_returned(&orch, "j", "t").await);
            assert_eq!(
                diagnostics.load(std::sync::atomic::Ordering::SeqCst),
                usize::from(!provider_hold),
            );
            assert_eq!(
                text(&orch, "SELECT state FROM turns WHERE id='t'").await,
                if provider_hold { "cancelled" } else { "failed" }
            );
            if provider_hold {
                assert_eq!(
                    text(
                        &orch,
                        "SELECT state FROM provider_limit_holds WHERE id='hold'"
                    )
                    .await,
                    "active"
                );
                assert_eq!(
                    text(&orch, "SELECT current_turn_id FROM jobs WHERE id='j'").await,
                    "held"
                );
                assert_eq!(
                    text(&orch, "SELECT state FROM turns WHERE id='held'").await,
                    "yielded"
                );
                assert_eq!(
                    text(&orch, "SELECT status FROM jobs WHERE id='j'").await,
                    "running"
                );
                assert!(projections.load(std::sync::atomic::Ordering::SeqCst) > 0);
            }
            if replacement {
                assert_eq!(
                    orch.process_state.get_current_turn_id("cold").as_deref(),
                    Some("successor")
                );
                let claim = orch.process_state.admission_claim("cold").unwrap();
                assert_eq!((claim.owner.as_str(), claim.generation), ("replacement", 2));
                assert_eq!(
                    text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
                    "live"
                );
                assert_eq!(text(&orch, "SELECT CAST(error_message IS NULL AND exit_reason IS NULL AS TEXT) FROM runs WHERE id='cold'").await, "1");
                assert_eq!(
                    text(&orch, "SELECT state FROM turns WHERE id='successor'").await,
                    "running"
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT state FROM runtime_admission_requests WHERE request_id='req'"
                    )
                    .await,
                    "active"
                );
            } else {
                assert_eq!(orch.process_state.has_process("cold"), Some(false));
                assert_eq!(
                    text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
                    "crashed"
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT state FROM runtime_admission_requests WHERE request_id='req'"
                    )
                    .await,
                    "released"
                );
            }
        }
    }

    #[derive(Clone)]
    struct CapturingWriter(Arc<Mutex<Vec<u8>>>);
    impl Write for CapturingWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    async fn lifecycle_fixture(
        name: &str,
    ) -> (
        Orchestrator,
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        lifecycle_fixture_with_gc(name, None).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_join_whose_slot_lands_on_a_new_shard_is_queued_again_and_charged() {
        let (orch, mut lease, mut snapshot) = lifecycle_fixture("ordinary-join-race.db").await;
        let key = "codex:k@codex-1".to_string();
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET claim_json=?1 WHERE request_id='req'",
                (format!(
                    "{{\"residentProcessUnits\":1,\"serverInstanceKey\":\"{key}\",\"logicalStreamUnits\":1}}"
                ),),
            )
            .await
            .unwrap();
        lease.resource_claim.server_instance_key = Some(key.clone());
        snapshot.runtime_capability.claim.server_instance_key = Some(key.clone());
        cairn_core_base::storage::persist_prepared_ordinary_launch(
            &orch.db.local,
            snapshot.clone(),
        )
        .await
        .unwrap();
        let enqueue_seq = || async {
            orch.db
                .local
                .query_opt_i64(
                    "SELECT enqueue_seq FROM runtime_admission_requests WHERE request_id='req'",
                    (),
                )
                .await
                .unwrap()
        };
        let place = enqueue_seq().await;

        let stale =
            cairn_core_base::storage::SharedServerRoom::new(std::collections::HashSet::from([
                key.clone()
            ]));
        let requeued = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::pin_shared_slot(&orch, &mut lease, &mut snapshot, &stale)
                    .map(|slot| matches!(slot, super::SharedSlot::Requeued))
            })
            .await
            .unwrap()
        };
        assert_eq!(requeued, Ok(true));
        let row = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, "queued");
        assert_eq!(
            row.resource_claim.server_instance_key.as_deref(),
            Some(key.as_str()),
            "not pinned"
        );
        assert_eq!(enqueue_seq().await, place, "queued in its place");

        let room = cairn_core_base::storage::SharedServerRoom::new(orch.codex_pool.joinable_keys());
        let now = chrono::Utc::now().timestamp();
        let decision = cairn_core_base::storage::lease_next_admission_within(
            &orch.db.local,
            "private-runtime",
            "lane",
            "owner",
            now,
            now + 300,
            cairn_core_base::storage::RuntimeResourceCapacity {
                resident_process_units: 0,
                logical_stream_units: u32::MAX,
            },
            None,
            None,
            cairn_core_base::storage::MemoryPriority::Interactive,
            None,
            None,
            Some(&room),
        )
        .await
        .unwrap();
        assert!(
            matches!(
                decision,
                cairn_core_base::storage::LeaseDecision::Blocked {
                    shortfall: cairn_core_base::storage::LaneShortfall::Units { active: 0, .. },
                    ..
                }
            ),
            "{decision:?}"
        );
    }

    /// An explicit operator ceiling, as the settings file would carry it.
    fn set_ceiling(orch: &Orchestrator, ceiling: u32) {
        orch.update_settings(crate::models::UpdateSettings {
            private_dedicated_process_capacity: Some(ceiling),
            ..Default::default()
        })
        .unwrap();
    }

    /// A further job with its own session, run, pending turn bound to that run,
    /// launch event, prepared snapshot and `queued` admission row in `lane`.
    async fn queue_launch(
        orch: &Orchestrator,
        template: &cairn_core_base::storage::PreparedOrdinaryLaunch,
        n: u32,
        run_status: &str,
    ) {
        queue_launch_with(
            orch,
            template,
            n,
            run_status,
            cairn_core_base::storage::PreparedSessionStart::New {
                session_id: format!("s{n}"),
            },
            None,
        )
        .await;
    }

    /// [`queue_launch`] with the prepared launch's session start and pinned
    /// account given; answers the launch it persisted.
    async fn queue_launch_with(
        orch: &Orchestrator,
        template: &cairn_core_base::storage::PreparedOrdinaryLaunch,
        n: u32,
        run_status: &str,
        session_start: cairn_core_base::storage::PreparedSessionStart,
        provider_account_id: Option<&str>,
    ) -> cairn_core_base::storage::PreparedOrdinaryLaunch {
        orch.db.local.execute_script(format!("\
            INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,current_session_id,created_at,updated_at) VALUES('j{n}','e','builder{n}','i','p','Builder','builder{n}','running','s{n}',1,1);\
            INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s{n}','j{n}','claude','open',1,1,1);\
            INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at) VALUES('r{n}','p','i','j{n}','s{n}','{run_status}','resume',1,1);\
            INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t{n}','s{n}','r{n}','j{n}',1,'pending','resume',1,1);\
            INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at) VALUES('ev{n}','r{n}','t{n}',1,'user','{{\"eventType\":\"user\",\"content\":\"queued {n}\",\"isError\":false}}',1,1);\
            INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at) VALUES('req{n}','private-runtime','lane','ordinary:r{n}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{n},'queued',NULL,0,NULL,1,1);"
        )).await.unwrap();
        let mut launch = template.clone();
        launch.request_id = format!("req{n}");
        launch.job_id = format!("j{n}");
        launch.run_id = format!("r{n}");
        launch.session_id = format!("s{n}");
        launch.turn_id = format!("t{n}");
        launch.session_start = session_start;
        launch.provider_account_id = provider_account_id.map(str::to_string);
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, launch.clone())
            .await
            .unwrap();
        launch
    }

    /// DDL cannot run inside the concurrent transactions `execute_script` opens.
    async fn exclusive_ddl(orch: &Orchestrator, sql: &'static str) {
        orch.db
            .local
            .exclusive(move |conn| {
                Box::pin(async move {
                    conn.execute(sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    async fn request_state(orch: &Orchestrator, id: &str) -> (String, Option<String>) {
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, id)
            .await
            .unwrap()
            .unwrap();
        (request.state, request.failure_detail)
    }

    async fn text(orch: &Orchestrator, sql: &str) -> String {
        orch.db
            .local
            .query_opt(sql.to_string(), (), |row| row.text(0))
            .await
            .unwrap()
            .unwrap()
    }

    /// One promotion pass, then every start it leased and every pass those
    /// starts trigger as they settle: the whole outcome of the trigger.
    fn promote_and_settle(orch: &Orchestrator) {
        super::promote_private_lane_blocking(orch, "lane").unwrap();
        orch.private_lanes.wait_for_passes();
    }

    /// Promote until `run` registers. A release re-triggers promotion in the
    /// background, so an explicit pass can find the next head already leased
    /// and mid-start; yielding lets that pass finish rather than racing it.
    /// Callers still assert the start count, so a double start is never hidden.
    async fn promote_until_started(orch: &Orchestrator, run: &str) {
        for _ in 0..200 {
            promote_and_settle(orch);
            if orch.process_state.has_process(run) == Some(true) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("{run} was never promoted");
    }

    /// The fixture's own `req` as the lane's one resident process.
    async fn hold_cold_active(orch: &Orchestrator) {
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='active' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        orch.process_state.prepare_admission_claim(
            "cold".into(),
            ProcessAdmissionClaim {
                request_id: "req".into(),
                workspace_key: "private-runtime".into(),
                launch_key: "ordinary:cold".into(),
                owner: "ordinary-session-promoter".into(),
                generation: 1,
            },
        );
        orch.process_state
            .register_process(
                "cold".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
    }

    /// `cold` as an idle warm process: its turn finished and the process
    /// parked. A pending turn would be a delivery awaiting this process, which
    /// keeps it from any idle retire.
    async fn park_cold_warm(orch: &Orchestrator) {
        orch.db
            .local
            .execute("UPDATE turns SET state='complete' WHERE id='t'", ())
            .await
            .unwrap();
        orch.process_state.transition_to_warm("cold");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn saturation_queues_launches_past_the_grace_without_crashing_them() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-saturation.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        queue_launch(&orch, &snapshot, 2, "starting").await;
        queue_launch(&orch, &snapshot, 3, "starting").await;

        // Both queued runs were created at t=1, far past the stale-run grace,
        // and neither has a process or an in-memory claim. Their durable
        // admission rows are the claim.
        assert_eq!(crate::runs::reap::reap_stale_runs(&orch), 0);
        for run in ["r2", "r3"] {
            assert_eq!(
                text(&orch, &format!("SELECT status FROM runs WHERE id='{run}'")).await,
                "starting",
                "{run} must stay queued, not crashed"
            );
        }
        let positions: Vec<_> =
            cairn_core_base::storage::provider_admission_records(&orch.db.local, &[])
                .await
                .unwrap()
                .into_iter()
                .filter(|projection| projection.position.is_some())
                .map(|projection| (projection.owner.run_id.unwrap(), projection.position))
                .collect();
        assert_eq!(
            positions,
            vec![("r2".to_string(), Some(1)), ("r3".to_string(), Some(2))]
        );

        assert!(crate::orchestrator::lifecycle::release_and_stop_process(
            &orch, "cold"
        ));
        promote_until_started(&orch, "r2").await;
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(request_state(&orch, "req3").await.0, "queued");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn promoter_cancels_a_terminal_runs_request_and_takes_the_next_without_failing_the_job_twice(
    ) {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-terminal-head.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        queue_launch(&orch, &snapshot, 3, "starting").await;

        promote_and_settle(&orch);

        assert_eq!(
            request_state(&orch, "req2").await,
            (
                "cancelled".to_string(),
                Some("run or turn is no longer launchable".to_string())
            )
        );
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(orch.process_state.has_process("r3"), Some(true));
        // The crash was already the job's outcome: no start failure on top.
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j2'").await,
            "running"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM runs WHERE job_id='j2'"
            )
            .await,
            "1"
        );
        assert_eq!(
            text(&orch, "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE run_id='r2' AND event_type<>'user'").await,
            "0"
        );
    }

    /// Make the fixture's queued launch an installed correction's: its pending
    /// turn `t` the job's head and the successor of an installed operation at
    /// the job's current history revision.
    async fn queue_correction(orch: &Orchestrator) {
        orch.db.local.execute_script(
            "INSERT INTO message_replacements (id, job_id, idempotency_key, request_payload,
                 expected_history_revision, send_generation, target_delivery_id, target_revision,
                 captured_turn_id, old_session_id, replacement_payload, cut_event_id,
                 cut_item_ordinal, continuation, stage, new_session_id, new_turn_id, new_run_id,
                 replacement_event_id, installed_revision, created_at)
               VALUES ('op', 'j', 'op', '{}', 0, 0, 'delivery', 0, 'old-turn', 'old-session',
                 '{\"text\":\"fixed\"}', 'cut', 0, '{\"kind\":\"cold\",\"reason\":\"r\",\"seed\":\"SEED\"}',
                 'installed', 's', 't', 'cold', 'corrected', 1, 1);
             INSERT INTO job_history_revisions(job_id, revision) VALUES ('j', 1);
             UPDATE jobs SET current_turn_id = 't' WHERE id = 'j';",
        ).await.unwrap();
    }

    async fn ownership_of_t(orch: &Orchestrator) -> super::CorrectionOwnership {
        orch.db
            .local
            .read(|conn| {
                Box::pin(async move {
                    cairn_db::storage::message_replacements::correction_ownership_conn(conn, "t")
                        .await
                })
            })
            .await
            .unwrap()
    }

    /// The promoter's final recheck, under the launch lock, delivers a queued
    /// correction only while its turn owns the job's current correction in the
    /// packet it is bound to. A stale packet is withdrawn and its turn
    /// cancelled, with no ordinary launch in its place; a packet blocked by a
    /// reserved edit is withdrawn but its turn kept, pending and unbound, for
    /// the edit to settle.
    #[tokio::test(flavor = "current_thread")]
    async fn a_queued_correction_starts_only_while_its_turn_owns_the_current_correction() {
        use super::CorrectionOwnership as Owned;
        let stale = "cancelled:launch_refused";
        for (case, mutation, ownership, detail, turn_after) in [
            ("current", "", Owned::Current, None, "running"),
            (
                "superseded",
                "UPDATE job_history_revisions SET revision = 2 WHERE job_id = 'j';",
                Owned::Stale,
                Some(super::STALE_CORRECTION_REFUSAL),
                stale,
            ),
            (
                "head-moved",
                "INSERT INTO turns (id, session_id, sequence, state, start_reason, created_at, updated_at)
                   VALUES ('elsewhere', 'elsewhere', 1, 'complete', 'initial', 1, 1);
                 UPDATE jobs SET current_turn_id = 'elsewhere' WHERE id = 'j';",
                Owned::Stale,
                Some(super::STALE_CORRECTION_REFUSAL),
                stale,
            ),
            (
                "orphaned-recovery",
                "DELETE FROM message_replacements; UPDATE turns SET start_reason = 'correction_recovery' WHERE id = 't';",
                Owned::Stale,
                Some(super::STALE_CORRECTION_REFUSAL),
                stale,
            ),
            (
                "rebound",
                "INSERT INTO runs (id, status, created_at, updated_at) VALUES ('later', 'starting', 1, 1);
                 UPDATE turns SET run_id = 'later' WHERE id = 't';",
                Owned::Current,
                Some("run or turn is no longer launchable"),
                "pending:later",
            ),
            (
                "reserved",
                "INSERT INTO message_replacements (id, job_id, idempotency_key, request_payload,
                     expected_history_revision, send_generation, target_delivery_id, target_revision,
                     captured_turn_id, captured_run_id, old_session_id, replacement_payload,
                     cut_event_id, cut_item_ordinal, stage, created_at)
                   VALUES ('edit', 'j', 'edit', '{}', 1, 0, 'corrected-delivery', 0, 't', 'cold',
                     's', '{\"text\":\"again\"}', 'corrected', 0, 'reserved', 2);",
                Owned::Blocked,
                Some(super::BLOCKED_CORRECTION_REFUSAL),
                "pending:",
            ),
        ] {
            let (orch, request, snapshot) =
                lifecycle_fixture(&format!("ordinary-correction-{case}.db")).await;
            queue_correction(&orch).await;
            if !mutation.is_empty() {
                // The turn "head-moved" points at and the run "rebound" points at
                // belong to no job: they exist only to satisfy foreign keys.
                orch.db.local.execute_batch(mutation).await.unwrap();
            }
            assert_eq!(ownership_of_t(&orch).await, ownership, "{case}");
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = starts.clone();
            let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );

            let started =
                super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
                    .unwrap();

            assert_eq!(started, detail.is_none(), "{case}");
            assert_eq!(
                starts.load(std::sync::atomic::Ordering::SeqCst),
                usize::from(detail.is_none()),
                "{case}: a refused correction starts nothing, ordinary fallback included"
            );
            let Some(detail) = detail else {
                continue;
            };
            assert_eq!(
                request_state(&orch, "req").await,
                ("cancelled".to_string(), Some(detail.to_string())),
                "{case}"
            );
            assert_eq!(
                text(
                    &orch,
                    "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'"
                )
                .await,
                format!("exited:{}", super::LAUNCH_SUPERSEDED_EXIT_REASON),
                "{case}"
            );
            let turn = if turn_after == stale {
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'"
            } else {
                "SELECT state || ':' || COALESCE(run_id, '') FROM turns WHERE id='t'"
            };
            assert_eq!(text(&orch, turn).await, turn_after, "{case}");
        }
    }

    /// An operator Stop while a correction's launch waits in the queue settles
    /// its turn, which then owns nothing: a later promotion of the packet, or
    /// any recovery, never delivers it.
    #[tokio::test(flavor = "current_thread")]
    async fn stopping_a_queued_correction_ends_its_ownership_and_nothing_delivers_it() {
        let (orch, _, _) = lifecycle_fixture("ordinary-stop-queued-correction.db").await;
        queue_correction(&orch).await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );

        crate::orchestrator::lifecycle::stop_job(&orch, "j").unwrap();
        promote_and_settle(&orch);

        assert_eq!(
            text(
                &orch,
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'"
            )
            .await,
            "cancelled:user_stop"
        );
        assert_eq!(
            ownership_of_t(&orch).await,
            super::CorrectionOwnership::Stale
        );
        assert_eq!(request_state(&orch, "req").await.0, "cancelled");
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_job_of_a_queued_launch_withdraws_its_row_and_leaves_the_job_steerable() {
        let (orch, _, _) = lifecycle_fixture("ordinary-stop-queued.db").await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();

        crate::orchestrator::lifecycle::stop_job(&orch, "j").unwrap();

        assert_eq!(request_state(&orch, "req").await.0, "cancelled");
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
            "exited"
        );
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t'").await,
            "cancelled"
        );
        assert!(
            !crate::messages::delivery::head_turn_active_sync(&orch.db.local, "j"),
            "a stopped queued launch must not leave the job reading as mid-turn"
        );
    }

    /// Deliver one push to `recipient` through a briefing on `turn`, the way a
    /// cold continuation does before it hands its launch to admission.
    async fn brief(orch: &Orchestrator, run: &str, turn: &str, recipient: &str) -> String {
        use crate::orchestrator::attention_push as attention;
        orch.db.local.execute_script(format!(
            "INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at) VALUES('brief-{turn}','{run}','{turn}',2,'attention:briefing','{{}}',1,1);"
        )).await.unwrap();
        let (id, _) = attention::push(
            &orch.db.local,
            recipient,
            "cairn://p/P/1",
            attention::Wake::Wake,
            attention::Boundary::Event,
            &format!("direct:{turn}"),
        )
        .await
        .unwrap();
        assert_eq!(
            attention::stamp_delivered(
                &orch.db.local,
                std::slice::from_ref(&id),
                &format!("brief-{turn}")
            )
            .await
            .unwrap(),
            1
        );
        id
    }

    /// Whether the push is pending again and its briefing gone: the state a
    /// delivery that never happened must leave.
    async fn delivery_returned(orch: &Orchestrator, recipient: &str, turn: &str) -> bool {
        let pending = crate::orchestrator::attention_push::list_pending(&orch.db.local, recipient)
            .await
            .unwrap()
            .len();
        let briefings = text(
            orch,
            &format!("SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE id='brief-{turn}'"),
        )
        .await;
        match (pending, briefings.as_str()) {
            (1, "0") => true,
            (0, "1") => false,
            other => panic!("a delivery is undone whole or not at all, got {other:?}"),
        }
    }

    /// A leased launch the promoter cancels never reached a process, so the
    /// wake its turn carried goes back to the queue rather than being spent.
    #[tokio::test(flavor = "current_thread")]
    async fn a_cancelled_launch_returns_its_turns_attention_delivery() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-cancel-returns-wake.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        brief(&orch, "r2", "t2", "j2").await;
        assert!(!delivery_returned(&orch, "j2", "t2").await);

        promote_and_settle(&orch);

        assert!(delivery_returned(&orch, "j2", "t2").await);
    }

    /// The same cancellation after the launch's run already went live (a lease
    /// requeued after its process ran) keeps the delivery: a process received
    /// that prompt, so returning the push would deliver it twice.
    #[tokio::test(flavor = "current_thread")]
    async fn a_cancelled_launch_keeps_a_delivery_its_run_already_carried() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-cancel-keeps-delivery.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        orch.db
            .local
            .execute("UPDATE runs SET started_at=1 WHERE id='r2'", ())
            .await
            .unwrap();
        brief(&orch, "r2", "t2", "j2").await;

        promote_and_settle(&orch);

        assert_eq!(request_state(&orch, "req2").await.0, "cancelled");
        assert!(!delivery_returned(&orch, "j2", "t2").await);
    }

    /// Boot recovery withdraws a queued row whose run settled while the runner
    /// was down, and returns the wake with it.
    #[tokio::test(flavor = "current_thread")]
    async fn recovery_withdrawal_returns_the_launchs_attention_delivery() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-recover-returns-wake.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        brief(&orch, "r2", "t2", "j2").await;

        super::recover_on_startup(&orch).await;

        assert_eq!(
            request_state(&orch, "req2").await,
            (
                "cancelled".to_string(),
                Some("run settled before admission".to_string())
            )
        );
        assert!(delivery_returned(&orch, "j2", "t2").await);
    }

    /// The orphan sweep cancels a queued private row and returns its wake in one
    /// write, so an interruption cannot leave a cancelled row (which no sweep
    /// revisits) beside a stamped wake. With the cancellation forced to fail,
    /// nothing moves; the next sweep then does both.
    #[tokio::test(flavor = "current_thread")]
    async fn an_interrupted_orphan_withdrawal_leaves_row_and_wake_together() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-orphan-atomic.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        brief(&orch, "r2", "t2", "j2").await;
        exclusive_ddl(
            &orch,
            "CREATE TRIGGER interrupt_withdrawal BEFORE UPDATE OF state ON runtime_admission_requests
             WHEN NEW.state = 'cancelled' BEGIN SELECT RAISE(ABORT, 'interrupted withdrawal'); END;",
        )
        .await;
        let sweep = |orch: Orchestrator| {
            tokio::task::spawn_blocking(move || {
                crate::execution::jobs::withdraw_orphaned_ordinary_admissions(&orch)
            })
        };

        assert_eq!(sweep(orch.clone()).await.unwrap(), 0);
        assert_eq!(request_state(&orch, "req2").await.0, "queued");
        assert!(
            !delivery_returned(&orch, "j2", "t2").await,
            "the failed write took the revert with it"
        );

        exclusive_ddl(&orch, "DROP TRIGGER interrupt_withdrawal").await;
        assert_eq!(sweep(orch.clone()).await.unwrap(), 1);
        assert_eq!(request_state(&orch, "req2").await.0, "cancelled");
        assert!(delivery_returned(&orch, "j2", "t2").await);
    }

    /// A warm process that won the launch race is handed the queued prompt.
    /// Delivery binds the turn to that already-live run before it sends, so if
    /// the send fails the run's `started_at` proves nothing: the wake must still
    /// come back. The successful send is the witness that the same setup
    /// otherwise delivers and keeps the stamp.
    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_warm_race_handoff_returns_the_wake_and_a_sent_one_keeps_it() {
        use super::super::lifecycle::testing::{assert_exact_delivery_refusal, RefusingControl};

        let reason = "queued warm handoff refused this prompt";
        for (has_control, refused) in [(false, false), (true, true), (true, false)] {
            let (orch, request, snapshot) = lifecycle_fixture(&format!(
                "ordinary-warm-race-wake-{has_control}-{refused}.db"
            ))
            .await;
            orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at) VALUES('warm','p','i','j','s','live',1,1,1)", ()).await.unwrap();
            brief(&orch, "cold", "t", "j").await;
            let delivered = Arc::new(Mutex::new(Vec::new()));
            let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let stdin = Arc::new(Mutex::new(has_control.then(|| {
                Box::new(RefusingControl {
                    open_error: "unexpected queued cold open",
                    next_send_error: refused.then_some(reason),
                    delivered: delivered.clone(),
                    receipt_reads: receipt_reads.clone(),
                }) as Box<dyn crate::agent_process::process::SessionControl>
            })));
            let handle = crate::agent_process::process::RunHandle::new(
                Arc::new(Mutex::new(None)),
                stdin,
                Some("s".into()),
                Some("j".into()),
            );
            orch.process_state
                .register_process("warm".into(), handle)
                .unwrap();
            orch.process_state.transition_to_warm("warm");
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
                starts.clone(),
            )));

            let identity = orch.process_state.capture_process_identity("warm").unwrap();
            let result = super::start_leased(
                &orch,
                super::OrdinaryLease::Private(request),
                snapshot.clone(),
            );

            assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert_eq!(
                text(&orch, "SELECT run_id FROM turns WHERE id='t'").await,
                "warm",
                "the turn was bound to the live warm run before the send"
            );
            if has_control && !refused {
                assert!(result.is_ok(), "{result:?}");
                assert!(delivered.lock().unwrap()[0].contains("queued hello"));
                assert!(!delivery_returned(&orch, "j", "t").await);
                continue;
            }
            let error = result.expect_err("the warm process did not take the prompt");
            assert!(delivery_returned(&orch, "j", "t").await);
            assert_eq!(started(&receipt_reads), 0);
            assert_eq!(
                orch.process_state.get_occupancy("warm"),
                Some(crate::agent_process::process::RunOccupancy::Idle),
                "failed delivery must release the attached successor"
            );
            if !refused {
                assert_eq!(
                    text(&orch, "SELECT state FROM turns WHERE id='t'").await,
                    "cancelled",
                    "missing control is withdrawal, not a provider refusal",
                );
                continue;
            }
            assert_eq!(error, reason);
            assert_exact_delivery_refusal(&orch, "warm", "t", reason).await;
            assert_eq!(
                text(
                    &orch,
                    "SELECT CAST(COUNT(*) AS TEXT) FROM events
                    WHERE run_id='cold' AND event_type='system:error'"
                )
                .await,
                "0",
            );

            // Hand a separately prepared turn to the same registration.
            orch.db.local.execute_script(
                "INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
                 VALUES('retry','s','warm','j',2,'t','pending','follow_up',2,2);
                 UPDATE jobs SET current_turn_id='retry' WHERE id='j';",
            ).await.unwrap();
            let retry = cairn_core_base::storage::PreparedOrdinaryLaunch {
                turn_id: "retry".into(),
                run_id: "warm".into(),
                prompt: "queued retry".into(),
                ..snapshot
            };
            {
                let lock = orch.job_launch_lock("j");
                let _guard = lock.lock().unwrap();
                super::super::lifecycle::deliver_prepared_warm_continuation(
                    &orch,
                    &orch.db.local,
                    "warm",
                    &retry,
                    "p",
                )
                .unwrap();
            }
            assert_eq!(
                orch.process_state.capture_process_identity("warm"),
                Some(identity)
            );
            assert!(delivered.lock().unwrap()[0].contains("queued retry"));
            assert_eq!(started(&receipt_reads), 1);
        }
    }

    /// Stopping a job whose launch is still queued settles the run and withdraws
    /// the row in one write, and that same write returns the wake, so the next
    /// resume redelivers it.
    #[tokio::test(flavor = "current_thread")]
    async fn stopping_a_queued_launch_returns_its_attention_delivery() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-stop-returns-wake.db").await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        brief(&orch, "cold", "t", "j").await;

        crate::orchestrator::lifecycle::stop_job(&orch, "j").unwrap();

        assert!(delivery_returned(&orch, "j", "t").await);
    }

    /// A start refused after a hold took the job (here the run queue's) is
    /// recorded as held: no transcript error, the run ends `supply_held`, the
    /// turn is withdrawn as `launch_refused`, the job waits `pending` and its
    /// wake goes back. With no hold the same refusal is a failure, Error and all.
    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_start_a_hold_owns_is_recorded_held_not_failed() {
        let error =
            "Queued: not paced, the work runs on agy, which has no subscription account to pace";
        held_refusal_leaves_a_replacement_alone(error).await;
        for armed in [true, false] {
            let (orch, _, _) =
                lifecycle_fixture(&format!("ordinary-held-refusal-{armed}.db")).await;
            brief(&orch, "cold", "t", "j").await;
            if armed {
                crate::orchestrator::wakes::arm_queue_hold(
                    &orch.db.local,
                    "j",
                    crate::orchestrator::wakes::HoldKind::Launch,
                    None,
                    1,
                )
                .await
                .unwrap();
            }

            super::terminalize_failed_start(
                &orch,
                "cold",
                "s",
                "j",
                "t",
                error,
                crate::orchestrator::attention_push::TurnDelivery::NeverSent,
                None,
                None,
            );

            assert!(delivery_returned(&orch, "j", "t").await, "armed={armed}");
            let errors = text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM events
                  WHERE run_id='cold' AND event_type='system:error'",
            )
            .await;
            let turn = text(
                &orch,
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'",
            )
            .await;
            let run = text(
                &orch,
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'",
            )
            .await;
            if armed {
                assert_eq!(errors, "0");
                assert_eq!(turn, "cancelled:launch_refused");
                assert_eq!(run, "crashed:supply_held");
                assert_eq!(
                    text(&orch, "SELECT status FROM jobs WHERE id='j'").await,
                    "pending"
                );
            } else {
                assert_eq!(errors, "1");
                assert_eq!(turn, "failed:");
                assert_eq!(run, "crashed:session_start_failed");
            }
        }
    }

    /// A late held refusal settles only what its own launch prepared: a newer
    /// run a replacement installed is not marked held, and its turn, reattached
    /// to that run, is not withdrawn.
    async fn held_refusal_leaves_a_replacement_alone(error: &str) {
        let (orch, _, _) = lifecycle_fixture("ordinary-held-refusal-replaced.db").await;
        crate::orchestrator::wakes::arm_queue_hold(
            &orch.db.local,
            "j",
            crate::orchestrator::wakes::HoldKind::Launch,
            None,
            1,
        )
        .await
        .unwrap();
        orch.db.local.execute_script(
            "INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('newer','p','i','j','s','starting','resume',5,5);
             UPDATE turns SET run_id='newer' WHERE id='t';",
        ).await.unwrap();

        super::terminalize_failed_start(
            &orch,
            "cold",
            "s",
            "j",
            "t",
            error,
            crate::orchestrator::attention_push::TurnDelivery::NeverSent,
            None,
            None,
        );

        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='newer'").await,
            "starting",
            "the replacement's run is not marked held"
        );
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t'").await,
            "pending",
            "a turn reattached to the replacement is not withdrawn"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'"
            )
            .await,
            "crashed:supply_held",
            "the refused run, which owns no turn now, is"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE event_type='system:error'"
            )
            .await,
            "0"
        );
    }

    /// Settling a queued launch is a side effect of the one
    /// `transitions::transition_run`, so the stop path and the start-failed path
    /// both withdraw the row and wake the promoter through it. A second copy of
    /// the transition once carried these effects for only one of the two paths.
    #[tokio::test(flavor = "current_thread")]
    async fn stop_and_start_failure_settle_queued_launches_through_one_transition() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-one-transition.db").await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();
        queue_launch(&orch, &snapshot, 2, "starting").await;
        let mut admission = orch.db.local.subscribe_provider_admission_changes();
        admission.mark_unchanged();

        crate::orchestrator::lifecycle::stop_job(&orch, "j").unwrap();

        assert_eq!(
            request_state(&orch, "req").await,
            (
                "cancelled".to_string(),
                Some("run exited before admission".to_string())
            )
        );
        assert!(
            admission.has_changed().unwrap(),
            "the stop path woke the promoter"
        );
        admission.mark_unchanged();

        crate::execution::jobs::mark_job_start_failed(&orch, &orch.db.local, "j2", "boom", false)
            .await;

        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='r2'").await,
            "crashed"
        );
        assert_eq!(
            request_state(&orch, "req2").await,
            (
                "cancelled".to_string(),
                Some("run crashed before admission".to_string())
            )
        );
        assert!(
            admission.has_changed().unwrap(),
            "the start-failed path woke the promoter"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn blocked_head_evicts_one_unprotected_warm_process_under_a_unit_ceiling() {
        let gc = Arc::new(crate::agent_process::gc::WarmProcessGC::with_probe(
            6,
            Arc::new(crate::agent_process::memory::StubMemoryProbe::new(Some(
                crate::agent_process::memory::SystemMemory {
                    total: 64 << 30,
                    available: 32 << 30,
                },
            ))),
        ));
        let (orch, _, snapshot) =
            lifecycle_fixture_with_gc("ordinary-unit-eviction.db", Some(gc)).await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        park_cold_warm(&orch).await;
        queue_launch(&orch, &snapshot, 2, "starting").await;

        // The ceiling is full, so the head is blocked; nothing is mid-spawn,
        // so the promoter gives up the idle warm process holding the unit.
        promote_and_settle(&orch);
        assert_eq!(orch.process_state.has_process("cold"), Some(false));
        assert_eq!(request_state(&orch, "req").await.0, "released");

        promote_until_started(&orch, "r2").await;
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn promoter_continues_a_launch_whose_own_enqueue_claim_is_still_held() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-own-claim.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
            starts.clone(),
        )));
        // The enqueuer drops its claim just after the row commits; a promoter
        // that leased the row in between is continuing that same launch.
        let enqueue_claim = orch.claim_job_launch("j", "cold");
        assert!(
            super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap()
        );
        drop(enqueue_claim);
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn enqueue_holds_the_launch_claim_until_the_row_is_durable() {
        let (orch, _, _) = lifecycle_fixture("ordinary-claim-ordering.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        orch.db
            .local
            .execute_script(
                "DELETE FROM runtime_admission_requests WHERE request_id='req';
                 UPDATE turns SET run_id=NULL WHERE id='t';",
            )
            .await
            .unwrap();
        exclusive_ddl(
            &orch,
            "CREATE TRIGGER refuse_admission BEFORE INSERT ON runtime_admission_requests
             BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END;",
        )
        .await;
        let prepared = |orch: &Orchestrator| super::PreparedJob {
            launch_branch: None,
            resume_json: None,
            job_id: "j".into(),
            project_id: "p".into(),
            run_id: "cold".into(),
            session_id: "s".into(),
            session_start: crate::backends::SessionStart::New {
                session_id: "s".into(),
            },
            prompt: "queued hello".into(),
            job_model: None,
            agent_config: None,
            artifact_schema_info: None,
            execution_id: Some("e".into()),
            turn_id: "t".into(),
            start_reason: crate::models::TurnStartReason::FollowUp,
            origin: cairn_core_base::storage::LaunchOrigin::Background,
            launch_claim: Some(orch.claim_job_launch("j", "cold")),
        };
        let identity = || {
            Some(cairn_core_base::identity::UserIdentity {
                user_id: "u".into(),
                email: "u@example.com".into(),
                name: "U".into(),
                claude_auth: None,
                codex_auth: None,
                github_token: None,
            })
        };

        let mut failed = prepared(&orch);
        assert!(super::enqueue_or_start(&orch, &mut failed, identity()).is_err());
        assert!(
            failed.launch_claim.is_some(),
            "a launch whose admission row never became durable still holds its claim"
        );
        assert_eq!(orch.claimed_launch_run("j").as_deref(), Some("cold"));
        drop(failed);

        exclusive_ddl(&orch, "DROP TRIGGER refuse_admission").await;
        orch.db
            .local
            .execute("UPDATE turns SET run_id=NULL WHERE id='t'", ())
            .await
            .unwrap();
        let mut queued = prepared(&orch);
        assert!(!super::enqueue_or_start(&orch, &mut queued, identity()).unwrap());
        assert!(queued.launch_claim.is_none());
        assert_eq!(
            text(&orch, "SELECT run_id FROM turns WHERE id='t'").await,
            "cold",
            "the prepared turn is bound to its run from enqueue"
        );
        assert_eq!(
            text(&orch, "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests WHERE launch_key='ordinary:cold'").await,
            "1"
        );
    }

    /// A measured host with ample headroom, so only the ceiling decides.
    fn roomy_gc() -> Arc<crate::agent_process::gc::WarmProcessGC> {
        Arc::new(crate::agent_process::gc::WarmProcessGC::with_probe(
            6,
            Arc::new(crate::agent_process::memory::StubMemoryProbe::new(Some(
                crate::agent_process::memory::SystemMemory {
                    total: 64 << 30,
                    available: 32 << 30,
                },
            ))),
        ))
    }

    /// Wait for `run` to register WITHOUT promoting: the trigger under test
    /// must have scheduled the pass itself, as no sweep runs in these tests.
    async fn wait_until_started(orch: &Orchestrator, run: &str) {
        for _ in 0..500 {
            if orch.process_state.has_process(run) == Some(true) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("{run} was never promoted by its own trigger");
    }

    /// Process teardown callbacks release on plain OS threads (the provider
    /// reader and exit watcher), which carry no Tokio runtime context. The unit
    /// they free must still wake the queue head immediately.
    #[tokio::test(flavor = "current_thread")]
    async fn release_off_the_runtime_promotes_the_queue_head_without_the_sweep() {
        let (orch, _, snapshot) =
            lifecycle_fixture_with_gc("ordinary-off-runtime-release.db", Some(roomy_gc())).await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        queue_launch(&orch, &snapshot, 2, "starting").await;

        let releaser = orch.clone();
        let released = std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            crate::orchestrator::lifecycle::release_and_stop_process(&releaser, "cold")
        })
        .join()
        .unwrap();
        assert!(released);

        wait_until_started(&orch, "r2").await;
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(request_state(&orch, "req").await.0, "released");
    }

    async fn lifecycle_fixture_with_gc(
        name: &str,
        warm_gc: Option<Arc<crate::agent_process::gc::WarmProcessGC>>,
    ) -> (
        Orchestrator,
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        let root = tempfile::tempdir().unwrap().keep();
        let repo = root.to_string_lossy().replace('\'', "''");
        db.execute_script(format!("\
            INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);\
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','P','{repo}',1,1);\
            INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at) VALUES('i','p',1,'I','active','active','none',1,1);\
            INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','r','i','p','running',1,1);\
            INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,current_session_id,created_at,updated_at) VALUES('j','e','builder','i','p','Builder','builder','running','s',1,1);\
            INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s','j','claude','open',1,1,1);\
            INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at) VALUES('cold','p','i','j','s','starting','resume',1,1);\
            INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','cold','j',1,'pending','resume',1,1);\
            INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at) VALUES('ev','cold','t',1,'user','{{\"eventType\":\"user\",\"content\":\"queued hello\",\"isError\":false}}',1,1);\
            INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at) VALUES('req','private-runtime','lane','ordinary:cold','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,1,'leased','ordinary-session-promoter',1,9999999999,1,1);"
        )).await.unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            root.join("config"),
            crate::surface_testing::surface_ports(),
        )
        .boot_at(0)
        .warm_gc(warm_gc)
        .build();
        let request = cairn_core_base::storage::get_admission_request(&db, "req")
            .await
            .unwrap()
            .unwrap();
        let snapshot = cairn_core_base::storage::PreparedOrdinaryLaunch {
            launch_branch: None,
            resume_json: None,
            request_id: "req".into(), job_id: "j".into(), run_id: "cold".into(), session_id: "s".into(), turn_id: "t".into(), execution_id: "e".into(), prompt: "queued hello".into(), reason: crate::models::TurnStartReason::FollowUp,
            session_start: cairn_core_base::storage::PreparedSessionStart::New { session_id: "s".into() }, model: String::new(), agent_config: serde_json::Value::Null, output_schema: None,
            runtime_capability: serde_json::from_value(serde_json::json!({"class":"dedicated_process","lane":"lane","host_requirement":{"requirement":"resident_on","host_kind":"runner"},"claim":{"resident_process_units":1,"server_instance_key":null,"logical_stream_units":1,"estimated_memory_bytes":null},"supports_warm_reuse":true})).unwrap(),
            provider_account_id: None, identity_override: None, origin: cairn_core_base::storage::LaunchOrigin::Background, created_at: 1,
        };
        (orch, request, snapshot)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn deferred_supply_refusal_keeps_reloaded_addressed_input() {
        let (orch, request, mut snapshot) =
            lifecycle_fixture("ordinary-deferred-supply-context.db").await;
        let config = tempfile::tempdir().unwrap();
        let mut store = crate::credentials::CredentialStore {
            user_id: "test-user".into(),
            accounts: Vec::new(),
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: config.path().to_path_buf(),
        };
        let account = store
            .add_account(
                crate::credentials::ApiProvider::Anthropic,
                "Managed".into(),
                crate::credentials::ProviderAuth::ClaudeProfile { oauth: None },
                None,
                1,
            )
            .id;
        orch.save_credential_store(store).unwrap();
        let input =
            serde_json::json!({"cause":"addressed","message":"original-inline-input"}).to_string();
        snapshot.resume_json = Some(input.clone());
        snapshot.provider_account_id = Some(account.clone());
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        let db = orch.db.clone();
        let services = orch.services.clone();
        let credentials = orch.get_credential_store();
        drop(orch);
        let orch = Orchestrator::builder(
            db,
            services,
            config.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .credential_store(credentials)
        .boot_at(0)
        .build();
        // Supply disappears after preparation and a runner restart. Promotion
        // must use the durable snapshot, not the enqueuer's in-memory context.
        orch.record_account_health(
            &account,
            Vec::new(),
            Some(crate::credentials::AccountBlock::Declared(4_102_444_800)),
        )
        .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET current_turn_id='t' WHERE id='j'", ())
            .await
            .unwrap();
        let reloaded =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(reloaded.resume_json.as_deref(), Some(input.as_str()));
        let mut registration = None;
        let mut delivery = crate::orchestrator::attention_push::TurnDelivery::Unknown;
        let error = super::start_leased_inner(
            &orch,
            &super::OrdinaryLease::Private(request),
            reloaded,
            None,
            &mut registration,
            &mut delivery,
        )
        .unwrap_err();
        assert!(error.contains("no longer available"), "{error}");
        let held = crate::orchestrator::wakes::active_supply_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(held.kind, crate::orchestrator::wakes::HoldKind::Resume);
        assert_eq!(held.resume_json.as_deref(), Some(input.as_str()));
        assert!(held.retry_not_before.is_some());
        assert_ne!(held.boundary_source, "queue");
        assert_ne!(orch.process_state.has_process("cold"), Some(true));
    }

    async fn hold_after_last_account_removed(
        name: &str,
        reason: crate::models::TurnStartReason,
        pinned_model: bool,
    ) -> (Orchestrator, crate::orchestrator::wakes::ProviderLimitHold) {
        let (orch, request, mut snapshot) = lifecycle_fixture(name).await;
        if pinned_model {
            orch.db
                .local
                .execute(
                    "UPDATE jobs SET agent_config_id='builder', model='opus' WHERE id='j'",
                    (),
                )
                .await
                .unwrap();
        }
        let account = orch
            .add_account(
                crate::credentials::ApiProvider::Anthropic,
                "Managed".into(),
                crate::credentials::ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap()
            .id;
        snapshot.reason = reason;
        snapshot.provider_account_id = Some(account.clone());
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET current_turn_id='t' WHERE id='j'", ())
            .await
            .unwrap();
        orch.remove_account(&account).unwrap();
        let prepared =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req")
                .await
                .unwrap()
                .unwrap();
        let mut registration = None;
        let mut delivery = crate::orchestrator::attention_push::TurnDelivery::Unknown;
        let error = super::start_leased_inner(
            &orch,
            &super::OrdinaryLease::Private(request),
            prepared,
            None,
            &mut registration,
            &mut delivery,
        )
        .unwrap_err();
        assert!(error.contains("no longer available"), "{error}");
        assert_ne!(orch.process_state.has_process("cold"), Some(true));
        assert!(
            crate::orchestrator::wakes::settle_supply_held_start(
                &orch,
                &orch.db.local,
                "j",
                &error
            )
            .await
            .unwrap(),
            "an empty provider holds the launch"
        );
        let held = crate::orchestrator::wakes::active_supply_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .unwrap();
        assert_ne!(held.boundary_source, "queue");
        assert!(held.retry_not_before.is_none());
        let observed = held.observed_text.clone().unwrap_or_default();
        assert!(
            observed.contains(&account) && observed.contains("No Claude account remains"),
            "{observed}"
        );
        (orch, held)
    }

    async fn supply_pass(orch: &Orchestrator) {
        crate::orchestrator::wakes::release_holds_on_supply_change(
            orch,
            chrono::Utc::now().timestamp(),
        )
        .await;
    }

    async fn hold_standing(orch: &Orchestrator, hold_id: &str) -> (String, i64, Option<String>) {
        orch.db
            .local
            .query_opt(
                "SELECT state, launch_attempts, observed_text FROM provider_limit_holds WHERE id=?1",
                (hold_id.to_string(),),
                |row| Ok((row.text(0)?, row.i64(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn assert_released(orch: &Orchestrator, hold_id: &str) {
        let (state, attempts, _) = hold_standing(orch, hold_id).await;
        assert!(state != "active" || attempts > 0, "{state} {attempts}");
    }

    async fn assert_held_until_an_account_is_added(
        orch: &Orchestrator,
        held: &crate::orchestrator::wakes::ProviderLimitHold,
    ) {
        supply_pass(orch).await;
        assert_eq!(
            hold_standing(orch, &held.id).await,
            ("active".to_string(), 0, held.observed_text.clone()),
            "no account was added, so the hold stays"
        );
        orch.add_account(
            crate::credentials::ApiProvider::Anthropic,
            "Fresh".into(),
            crate::credentials::ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
        supply_pass(orch).await;
        assert_released(orch, &held.id).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_launch_whose_last_account_left_the_queue_holds_until_one_is_added() {
        let (orch, held) = hold_after_last_account_removed(
            "ordinary-last-account-removed.db",
            crate::models::TurnStartReason::FollowUp,
            false,
        )
        .await;
        assert_eq!(held.kind, crate::orchestrator::wakes::HoldKind::Resume);
        assert_held_until_an_account_is_added(&orch, &held).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_pinned_cold_start_whose_last_account_left_holds_until_one_is_added() {
        let (orch, held) = hold_after_last_account_removed(
            "ordinary-last-account-removed-pinned.db",
            crate::models::TurnStartReason::Initial,
            true,
        )
        .await;
        assert_eq!(held.kind, crate::orchestrator::wakes::HoldKind::Launch);
        assert_held_until_an_account_is_added(&orch, &held).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cold_start_that_selection_cannot_place_releases_to_report_it() {
        let (orch, held) = hold_after_last_account_removed(
            "ordinary-last-account-removed-unplaced.db",
            crate::models::TurnStartReason::Initial,
            false,
        )
        .await;
        assert_eq!(held.kind, crate::orchestrator::wakes::HoldKind::Launch);
        supply_pass(&orch).await;
        assert_released(&orch, &held.id).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn startup_recovers_queued_and_leased_private_work_without_duplicate_backend_start() {
        for initial_state in ["queued", "leased"] {
            let (orch, _, snapshot) =
                lifecycle_fixture(&format!("ordinary-startup-recovery-{initial_state}.db")).await;
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            // Recovery promotes on the blocking pool, so the backend must be
            // reachable from that thread, and it must keep counting so a
            // duplicate start is observed rather than hidden.
            let counted = starts.clone();
            let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
            cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
                .await
                .unwrap();
            if initial_state == "queued" {
                orch.db.local.execute(
                    "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
                    (),
                ).await.unwrap();
            }

            super::recover_on_startup(&orch).await;
            super::recover_on_startup(&orch).await;
            promote_and_settle(&orch);

            assert_eq!(
                starts.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "{initial_state} startup recovery must start the backend exactly once"
            );
            assert_eq!(orch.process_state.has_process("cold"), Some(true));
        }
    }

    /// A launch this boot leased before startup recovery reaches the admission
    /// step (a watchdog successor, an early operator send) keeps its lease: its
    /// start completes, its row stays the live process's, and recovery does
    /// not hand the row to a second start.
    #[tokio::test(flavor = "current_thread")]
    async fn startup_recovery_spares_a_launch_this_boot_already_leased() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-startup-boot-fence.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        cairn_core_base::storage::persist_prepared_ordinary_launch(
            &orch.db.local,
            snapshot.clone(),
        )
        .await
        .unwrap();
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();
        let owner = super::private_lease_owner(&orch);
        let now = chrono::Utc::now().timestamp();
        let lease = match cairn_core_base::storage::lease_next_admission_within(
            &orch.db.local,
            "private-runtime",
            "lane",
            &owner,
            now,
            now + 300,
            cairn_core_base::storage::RuntimeResourceCapacity {
                resident_process_units: u32::MAX,
                logical_stream_units: u32::MAX,
            },
            None,
            None,
            cairn_core_base::storage::MemoryPriority::Interactive,
            None,
            None,
            None,
        )
        .await
        .unwrap()
        {
            cairn_core_base::storage::LeaseDecision::Leased(lease) => lease,
            other => panic!("expected a lease, got {other:?}"),
        };

        // Recovery runs between this boot's lease and its start.
        super::recover_on_startup(&orch).await;
        assert_eq!(
            request_state(&orch, "req").await,
            ("leased".to_string(), None),
            "this boot's lease is not requeued"
        );
        assert!(
            super::start_leased(&orch, super::OrdinaryLease::Private(lease), snapshot).unwrap()
        );

        // Recovery after the start leaves the live process's row alone too.
        super::recover_on_startup(&orch).await;
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.state, "active");
        assert_eq!(request.lease_owner.as_deref(), Some(owner.as_str()));
        assert_eq!(request.lease_generation, 2);
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(orch.process_state.has_process("cold"), Some(true));
        let status = text(&orch, "SELECT status FROM runs WHERE id='cold'").await;
        assert_ne!(status, "crashed");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn watchdog_reclaim_cannot_start_the_same_prepared_launch_twice() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-watchdog-reclaim.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );

        super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap();
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET lease_expires_at = 1 WHERE request_id = 'req'",
            (),
        ).await.unwrap();
        assert_eq!(
            cairn_core_base::storage::reap_expired_admissions(&orch.db.local, 2)
                .await
                .unwrap(),
            1
        );
        promote_and_settle(&orch);

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1,
            "watchdog reclamation must not cross the backend start boundary for a consumed prepared launch");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stale_generation_terminal_callback_cannot_release_replacement_claim() {
        let (orch, _, _) = lifecycle_fixture("ordinary-stale-terminal.db").await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state = 'active', lease_owner = 'replacement', lease_generation = 2, lease_expires_at = 9999999999 WHERE request_id = 'req'",
            (),
        ).await.unwrap();

        assert!(!cairn_core_base::storage::finish_admission_by_launch_key(
            &orch.db.local,
            "private-runtime",
            "ordinary:cold",
            "ordinary-session-promoter",
            1,
            "released",
            None,
            3,
        )
        .await
        .unwrap());
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                request.state.as_str(),
                request.lease_owner.as_deref(),
                request.lease_generation
            ),
            ("active", Some("replacement"), 2)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn warm_eviction_releases_the_dedicated_process_claim_exactly_once() {
        let (orch, _, _) = lifecycle_fixture("ordinary-warm-eviction.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state = 'active' WHERE request_id = 'req'",
                (),
            )
            .await
            .unwrap();
        orch.process_state.prepare_admission_claim(
            "cold".into(),
            ProcessAdmissionClaim {
                request_id: "req".into(),
                workspace_key: "private-runtime".into(),
                launch_key: "ordinary:cold".into(),
                owner: "ordinary-session-promoter".into(),
                generation: 1,
            },
        );
        orch.process_state
            .register_process(
                "cold".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
        orch.process_state.transition_to_warm("cold");

        assert!(crate::orchestrator::lifecycle::release_and_stop_process(
            &orch, "cold"
        ));
        assert!(
            !crate::orchestrator::lifecycle::release_and_stop_process(&orch, "cold"),
            "a repeated eviction callback must find neither a process nor a claim"
        );
        assert_eq!(orch.process_state.take_admission_claim("cold"), None);
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.state, "released");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn process_death_retains_claim_until_release_retry_succeeds_and_fences_stale_callback() {
        let (orch, _, _) = lifecycle_fixture("ordinary-death-release-retry.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state = 'active' WHERE request_id = 'req'",
                (),
            )
            .await
            .unwrap();
        orch.process_state.prepare_admission_claim(
            "cold".into(),
            ProcessAdmissionClaim {
                request_id: "req".into(),
                workspace_key: "private-runtime".into(),
                launch_key: "ordinary:cold".into(),
                owner: "ordinary-session-promoter".into(),
                generation: 1,
            },
        );
        orch.process_state
            .register_process(
                "cold".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
        orch.db
            .local
            .exclusive(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "CREATE TRIGGER fail_process_release BEFORE UPDATE OF state ON runtime_admission_requests
                         WHEN NEW.state = 'released' BEGIN SELECT RAISE(ABORT, 'injected release failure'); END;",
                        (),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        crate::orchestrator::lifecycle::finalize_run(
            &orch,
            "cold",
            crate::models::RunStatus::Crashed,
        );
        assert!(!crate::orchestrator::lifecycle::release_and_stop_process(
            &orch, "cold"
        ));
        assert!(
            orch.process_state.admission_claim("cold").is_some(),
            "a transient release failure must retain the dead handle's retry carrier"
        );

        orch.db
            .local
            .exclusive(|conn| {
                Box::pin(async move {
                    conn.execute("DROP TRIGGER fail_process_release", ())
                        .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        assert!(crate::orchestrator::lifecycle::release_and_stop_process(
            &orch, "cold"
        ));
        assert!(orch.process_state.admission_claim("cold").is_none());
        let released = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(released.state, "released");

        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='active', lease_owner='replacement', lease_generation=2 WHERE request_id='req'",
            (),
        ).await.unwrap();
        assert!(!crate::orchestrator::lifecycle::release_and_stop_process(
            &orch, "cold"
        ));
        let replacement = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                replacement.state.as_str(),
                replacement.lease_owner.as_deref(),
                replacement.lease_generation
            ),
            ("active", Some("replacement"), 2)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn promoted_cold_releases_its_lease_and_delivers_to_the_warm_process_without_starting_backend(
    ) {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-warm-race.db").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at) VALUES('warm','p','i','j','s','live',1,1)", ()).await.unwrap();
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let stdin = Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(CapturingWriter(
                bytes.clone(),
            ))),
        )));
        let handle = crate::agent_process::process::RunHandle::new(
            Arc::new(Mutex::new(None)),
            stdin,
            Some("s".into()),
            Some("j".into()),
        );
        orch.process_state
            .register_process("warm".into(), handle)
            .unwrap();
        orch.process_state.transition_to_warm("warm");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
            starts.clone(),
        )));

        super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap();

        let state = orch
            .db
            .local
            .query_opt(
                "SELECT state FROM runtime_admission_requests WHERE request_id='req'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state, "cancelled",
            "the unused cold lease must be generation-fenced and released"
        );
        // No process ever ran for the cold run, so nothing crashed.
        assert_eq!(
            text(
                &orch,
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'"
            )
            .await,
            "exited:warm_race_reused"
        );
    }

    /// cairn/5050: an automatic retry reserves its turn `running` on its launch
    /// run before admission, so a launch withdrawn before any process settles
    /// that reserved turn too instead of leaving it running on an exited run.
    #[tokio::test(flavor = "current_thread")]
    async fn a_withdrawn_retry_launch_settles_the_turn_it_reserved() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-withdrawn-retry.db").await;
        orch.db
            .local
            .execute(
                "UPDATE turns SET state='running', start_reason='retry', started_at=1 WHERE id='t'",
                (),
            )
            .await
            .unwrap();
        orch.process_state
            .register_process(
                "existing".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
        orch.process_state.begin_turn("existing", "existing-turn");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
            starts.clone(),
        )));

        assert!(
            !super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap()
        );

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(
            request_state(&orch, "req").await,
            (
                "cancelled".to_string(),
                Some("same-session process is not warm and idle".to_string())
            )
        );
        assert_eq!(
            text(
                &orch,
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'"
            )
            .await,
            format!("cancelled:{}", crate::models::TurnEndReason::LaunchRefused)
        );
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
            "exited"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn promoted_cold_never_writes_to_a_non_idle_same_session_process() {
        for (name, occupancy) in [("starting", 0_u8), ("awaiting-host", 2_u8)] {
            let (orch, request, snapshot) =
                lifecycle_fixture(&format!("ordinary-non-warm-race-{name}.db")).await;
            let bytes = Arc::new(Mutex::new(Vec::new()));
            let handle = crate::agent_process::process::RunHandle::new(
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(Some(
                    cairn_models::session::claude::ClaudeControl::boxed(Box::new(CapturingWriter(
                        bytes.clone(),
                    ))),
                ))),
                Some("s".into()),
                Some("j".into()),
            );
            orch.process_state
                .register_process("existing".into(), handle)
                .unwrap();
            if occupancy > 0 {
                orch.process_state.begin_turn("existing", "existing-turn");
            }
            if occupancy == 2 {
                orch.process_state
                    .yield_for_host("existing", "existing-turn");
            }
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
                starts.clone(),
            )));

            assert!(
                !super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
                    .unwrap()
            );
            assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert!(
                bytes.lock().unwrap().is_empty(),
                "{name} process received concurrent stdin"
            );
            assert_eq!(
                cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "cancelled"
            );
        }
    }

    /// The run, turn, wake and job a withdrawn launch must leave: the run
    /// settled without a crash, its turn cancelled rather than failed, the wake
    /// back in the queue, nothing left for the stale-run reaper to invent a
    /// crash from, and a job that runs on `rival` (the run that superseded the
    /// launch) and rests resumable once `rival` ends.
    async fn assert_withdrawn_without_a_crash(orch: &Orchestrator, detail: &str, rival: &str) {
        assert_eq!(
            request_state(orch, "req").await,
            ("cancelled".to_string(), Some(detail.to_string()))
        );
        assert_eq!(
            text(
                orch,
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'"
            )
            .await,
            format!("exited:{}", super::LAUNCH_SUPERSEDED_EXIT_REASON),
            "the run is settled the moment the lease closes, not left to the reaper"
        );
        assert_eq!(
            text(
                orch,
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'"
            )
            .await,
            "cancelled:launch_refused",
            "a superseded launch's turn is not failed work"
        );
        assert_eq!(
            text(
                orch,
                "SELECT COALESCE(failure_reason, '') FROM turns WHERE id='t'"
            )
            .await,
            detail,
            "the refusal is read off the turn"
        );
        assert!(delivery_returned(orch, "j", "t").await);
        // The run was created at t=1, far past the grace; were it still
        // `starting`, this is the sweep that would have crashed it.
        assert_eq!(crate::runs::reap::reap_stale_runs(orch), 0);
        assert_eq!(
            text(orch, "SELECT status FROM runs WHERE id='cold'").await,
            "exited"
        );
        // The projection reads the job's node from its execution's recipe; a
        // shipping recipe keeps the builder off the long-running (Idle) path.
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "r", "name": "R", "description": null, "trigger": "manual",
                "nodes": [
                    {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
                ],
                "edges": []
            },
            "agents": {}, "skills": {},
            "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
            "delegatedPackets": [], "createdAt": 1
        })
        .to_string();
        orch.db
            .local
            .execute("UPDATE executions SET snapshot=?1 WHERE id='e'", [snapshot])
            .await
            .unwrap();
        let derived = || async {
            orch.db
                .local
                .read(|conn| {
                    Box::pin(async move {
                        crate::execution::advancement::recompute_job_status_conn(conn, "j").await
                    })
                })
                .await
                .unwrap()
        };
        assert_eq!(
            derived().await,
            crate::models::JobStatus::Running,
            "the superseding run is the job's live work"
        );
        orch.db
            .local
            .execute(
                "UPDATE runs SET status='crashed', exit_reason='crash', exited_at=2, updated_at=2 WHERE id=?1",
                [rival],
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE turns SET state='interrupted', end_reason='crash', ended_at=2, updated_at=2
                   WHERE run_id=?1 AND state='running'",
                [rival],
            )
            .await
            .unwrap();
        assert_eq!(
            derived().await,
            crate::models::JobStatus::Pending,
            "with the rival gone and any served turn cut, the job rests resumable"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn session_fence_withdraws_closed_and_noncurrent_cold_and_warm_launches() {
        for warm in [false, true] {
            for closed in [false, true] {
                let (orch, request, snapshot) =
                    lifecycle_fixture(&format!("ordinary-session-fence-{warm}-{closed}.db")).await;
                brief(&orch, "cold", "t", "j").await;
                let bytes = Arc::new(Mutex::new(Vec::new()));
                if warm {
                    orch.db.local.execute(
                        "INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at) VALUES('warm','p','i','j','s','live',1,1)", (),
                    ).await.unwrap();
                    let handle = crate::agent_process::process::RunHandle::new(
                        Arc::new(Mutex::new(None)),
                        Arc::new(Mutex::new(Some(
                            cairn_models::session::claude::ClaudeControl::boxed(Box::new(
                                CapturingWriter(bytes.clone()),
                            )),
                        ))),
                        Some("s".into()),
                        Some("j".into()),
                    );
                    orch.process_state
                        .register_process("warm".into(), handle)
                        .unwrap();
                    orch.process_state.transition_to_warm("warm");
                }
                if closed {
                    orch.db
                        .local
                        .execute(
                            "UPDATE sessions SET status='closed',closed_at=2 WHERE id='s'",
                            (),
                        )
                        .await
                        .unwrap();
                } else {
                    // Even an open predecessor cannot receive work after the job
                    // moves to a successor.
                    orch.db.local.execute_script(
                        "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('successor','j','claude','open',2,2,2);
                         UPDATE jobs SET current_session_id='successor' WHERE id='j';",
                    ).await.unwrap();
                }
                let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let counted = starts.clone();
                let _backend =
                    crate::orchestrator::session::install_orchestrator_test_session_backend(
                        &orch,
                        move || Box::new(CountingBackend(counted.clone())),
                    );
                assert!(!super::start_leased(
                    &orch,
                    super::OrdinaryLease::Private(request),
                    snapshot,
                )
                .unwrap());
                assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
                assert!(
                    bytes.lock().unwrap().is_empty(),
                    "closed or stale warm process received input"
                );
                assert!(!orch.process_state.has_process("cold").unwrap_or(false));
                assert_eq!(
                    request_state(&orch, "req").await,
                    (
                        "cancelled".into(),
                        Some("session closed before launch".into())
                    )
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT status || ':' || exit_reason FROM runs WHERE id='cold'"
                    )
                    .await,
                    "exited:launch_superseded"
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT state || ':' || end_reason FROM turns WHERE id='t'"
                    )
                    .await,
                    "cancelled:launch_refused"
                );
                assert!(delivery_returned(&orch, "j", "t").await);
                if warm {
                    assert!(
                        orch.process_state.is_warm("warm"),
                        "fence must not consume the existing process"
                    );
                }
            }
        }
    }

    /// A promoted launch whose session's process is busy is withdrawn in favour
    /// of that process, which serves the returned wake at its next turn
    /// boundary. The launch's run must end with the withdrawal: left `starting`
    /// with no process and no cover, the reaper would settle it as a crash.
    #[tokio::test(flavor = "current_thread")]
    async fn a_launch_superseded_by_a_busy_same_session_process_settles_its_run_without_a_crash() {
        let (orch, request, snapshot) =
            lifecycle_fixture("ordinary-superseded-by-busy-process.db").await;
        brief(&orch, "cold", "t", "j").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at) VALUES('existing','p','i','j','s','live',1,1,1)", ()).await.unwrap();
        // The occupant genuinely serves a running turn of the session.
        orch.db.local.execute("INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at) VALUES('existing-turn','s','existing','j',99,'running','follow_up',1,1,1)", ()).await.unwrap();
        orch.process_state
            .register_process(
                "existing".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
        orch.process_state.begin_turn("existing", "existing-turn");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
            starts.clone(),
        )));

        assert!(
            !super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap()
        );

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_withdrawn_without_a_crash(
            &orch,
            "same-session process is not warm and idle",
            "existing",
        )
        .await;
    }

    /// cairn/9126: a same-session process whose own run already ended serves no
    /// turn and never reaches a boundary. Deferring to it refused every launch
    /// of the session until the runner shut down, so the launch reaps it and
    /// starts.
    #[tokio::test(flavor = "current_thread")]
    async fn a_same_session_process_whose_run_ended_is_reaped_and_the_launch_starts() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-finalized-occupant.db").await;
        brief(&orch, "cold", "t", "j").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at) VALUES('existing','p','i','j','s','crashed',1,1,1)", ()).await.unwrap();
        orch.process_state
            .register_process(
                "existing".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
        orch.process_state.begin_turn("existing", "existing-turn");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
            starts.clone(),
        )));

        let _ = super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot);

        assert!(
            orch.process_state.get_occupancy("existing").is_none(),
            "the finalized run's process is reaped"
        );
        assert_eq!(
            starts.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "and the launch goes on"
        );
        assert_ne!(
            request_state(&orch, "req").await.1.as_deref(),
            Some("same-session process is not warm and idle")
        );
    }

    /// A live run row is not ownership: an occupant registered as serving a
    /// turn that has already ended owns nothing, and is reaped like one whose
    /// run ended.
    #[tokio::test(flavor = "current_thread")]
    async fn a_live_run_whose_registered_turn_ended_is_reaped_and_the_launch_starts() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-ended-turn-occupant.db").await;
        brief(&orch, "cold", "t", "j").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at) VALUES('existing','p','i','j','s','live',1,1,1)", ()).await.unwrap();
        orch.db.local.execute("INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,created_at,started_at,ended_at,updated_at) VALUES('existing-turn','s','existing','j',99,'interrupted','follow_up','crash',1,1,1,1)", ()).await.unwrap();
        orch.process_state
            .register_process(
                "existing".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
        orch.process_state.begin_turn("existing", "existing-turn");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
            starts.clone(),
        )));

        let _ = super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot);

        assert!(orch.process_state.get_occupancy("existing").is_none());
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// The same withdrawal when another run of the job holds the launch claim.
    #[tokio::test(flavor = "current_thread")]
    async fn a_launch_superseded_by_a_competing_launch_settles_its_run_without_a_crash() {
        let (orch, request, snapshot) =
            lifecycle_fixture("ordinary-superseded-by-competing-launch.db").await;
        brief(&orch, "cold", "t", "j").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at) VALUES('rival','p','i','j','s','starting',1,1)", ()).await.unwrap();
        let _rival = orch.claim_job_launch("j", "rival");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::orchestrator::session::install_test_session_backend(Box::new(CountingBackend(
            starts.clone(),
        )));

        assert!(
            !super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap()
        );

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_withdrawn_without_a_crash(
            &orch,
            "session already has a process or competing launch",
            "rival",
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn restoration_failure_terminalizes_the_leased_generation_run_and_job() {
        let (orch, request, mut snapshot) =
            lifecycle_fixture("ordinary-restoration-failure.db").await;
        snapshot.agent_config = serde_json::Value::String("not an agent config".into());

        super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap_err();
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.state, "failed");
        assert_eq!(request.lease_generation, 1);
        assert_eq!(request.lease_owner.as_deref(), Some(super::OWNER));

        // Enqueue already reported success upstream, so the promoter itself must
        // leave no run stuck `starting` and no job stuck `running`.
        let run = orch
            .db
            .local
            .query_opt(
                "SELECT status, exit_reason FROM runs WHERE id='cold'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (run.0.as_str(), run.1.as_deref()),
            ("crashed", Some("session_start_failed"))
        );
        // The job's failure is recorded as a failed turn fact; the execution
        // projection derives the job's `failed` status from it.
        let turn_state = orch
            .db
            .local
            .query_opt("SELECT state FROM turns WHERE id='t'", (), |row| {
                row.text(0)
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn_state, "failed");
    }

    /// Registers like [`CountingBackend`] and, as Claude's reader does, tells the
    /// boot ramp that its process will report first output.
    struct ClaudeLikeBackend(Arc<std::sync::atomic::AtomicUsize>, std::time::Duration);

    impl AgentBackend for ClaudeLikeBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &crate::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::thread::sleep(self.1);
            let run_id = config.run_id;
            crate::execution::jobs::spawn_reports_first_output(orch, &run_id);
            orch.process_state
                .register_process(
                    run_id.clone(),
                    crate::agent_process::process::RunHandle::test_handle(
                        Some(config.session_start.session_id()),
                        None,
                    ),
                )
                .map_err(|error| error.to_string())?;
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    fn install_claude_like(
        orch: &Orchestrator,
    ) -> (Arc<std::sync::atomic::AtomicUsize>, impl Sized) {
        install_slow_claude_like(orch, std::time::Duration::ZERO)
    }

    /// [`install_claude_like`] with each start taking `delay`, so concurrent
    /// promotion passes overlap.
    fn install_slow_claude_like(
        orch: &Orchestrator,
        delay: std::time::Duration,
    ) -> (Arc<std::sync::atomic::AtomicUsize>, impl Sized) {
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            orch,
            move || Box::new(ClaudeLikeBackend(counted.clone(), delay)),
        );
        (starts, backend)
    }

    /// A restart's enqueue burst fires one promotion pass per launch. However
    /// those passes overlap, they share one window: no first output arrives
    /// here, so exactly four background spawns may ever start.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_promotion_passes_never_lease_past_the_boot_ramp_window() {
        let orch = ramp_fixture("boot-ramp-concurrent.db", 10).await;
        let (starts, _backend) =
            install_slow_claude_like(&orch, std::time::Duration::from_millis(50));
        let passes: Vec<_> = (0..10)
            .map(|_| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    super::promote_private_lane_blocking(&orch, "lane")
                })
            })
            .collect();
        for pass in passes {
            pass.await.unwrap().unwrap();
        }
        let settle = orch.clone();
        tokio::task::spawn_blocking(move || settle.private_lanes.wait_for_passes())
            .await
            .unwrap();
        assert_eq!(started(&starts), 4);
        assert_eq!(orch.private_lanes.warming_runs().len(), 4);
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests WHERE state IN ('leased','starting','active')"
            )
            .await,
            "4"
        );
    }

    /// A backend whose start of `gated` waits until the test opens its gate,
    /// then registers its process (or, with `fail`, refuses); every other run
    /// registers at once. Starts are counted per run, so a double start shows.
    struct GatedBackend {
        starts: StartCounts,
        gated: String,
        fail: bool,
        gate: Gate,
    }

    impl AgentBackend for GatedBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &crate::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            let run_id = config.run_id;
            *self
                .starts
                .lock()
                .unwrap()
                .entry(run_id.clone())
                .or_default() += 1;
            if run_id == self.gated {
                // Bounded, so a test that panics before opening the gate
                // reports its panic: an unbounded wait here holds the blocking
                // pool, and dropping the runtime while unwinding would wait on
                // it until the test harness kills the process.
                let (open, opened) = &*self.gate;
                let (guard, waited) = opened
                    .wait_timeout_while(
                        open.lock().unwrap(),
                        std::time::Duration::from_secs(10),
                        |open| !*open,
                    )
                    .unwrap();
                drop(guard);
                assert!(
                    !waited.timed_out(),
                    "run {run_id}'s gated start was never opened"
                );
                if self.fail {
                    return Err("injected start failure".into());
                }
            }
            orch.process_state
                .register_process(
                    run_id.clone(),
                    crate::agent_process::process::RunHandle::test_handle(
                        Some(config.session_start.session_id()),
                        None,
                    ),
                )
                .map_err(|error| error.to_string())?;
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    type StartCounts = Arc<Mutex<std::collections::HashMap<String, usize>>>;
    type Gate = Arc<(Mutex<bool>, std::sync::Condvar)>;

    fn install_gated(
        orch: &Orchestrator,
        gated: &str,
        fail: bool,
    ) -> (StartCounts, Gate, impl Sized) {
        let starts = StartCounts::default();
        let gate: Gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let (counted, held, gated) = (starts.clone(), gate.clone(), gated.to_string());
        let backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            orch,
            move || {
                Box::new(GatedBackend {
                    starts: counted.clone(),
                    gated: gated.clone(),
                    fail,
                    gate: held.clone(),
                })
            },
        );
        (starts, gate, backend)
    }

    fn open_gate(gate: &Gate) {
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
    }

    fn starts_of(starts: &StartCounts, run: &str) -> usize {
        starts.lock().unwrap().get(run).copied().unwrap_or(0)
    }

    async fn until_state(orch: &Orchestrator, id: &str, states: &[&str]) {
        for _ in 0..1_000 {
            if states.contains(&request_state(orch, id).await.0.as_str()) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!(
            "{id} never reached {states:?}; it is {}",
            request_state(orch, id).await.0
        );
    }

    async fn settle(orch: &Orchestrator) {
        let settling = orch.clone();
        tokio::task::spawn_blocking(move || settling.private_lanes.wait_for_passes())
            .await
            .unwrap();
    }

    fn promote_in_background(orch: &Orchestrator) {
        let orch = orch.clone();
        std::thread::spawn(move || super::promote_private_lane_blocking(&orch, "lane").unwrap());
    }

    /// The fixture's own request removed, so the lane holds only what a test
    /// queues.
    async fn empty_lane_fixture(
        name: &str,
        gc: Arc<crate::agent_process::gc::WarmProcessGC>,
    ) -> (
        Orchestrator,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        let (orch, _, snapshot) = lifecycle_fixture_with_gc(name, Some(gc)).await;
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        (orch, snapshot)
    }

    /// Mark `id`'s queued launch as one that reaches a hosted model.
    async fn needs_network(orch: &Orchestrator, id: &str) {
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET claim_json=json_set(claim_json,'$.requiresNetwork',json('true')) WHERE request_id=?1",
                (id.to_string(),),
            )
            .await
            .unwrap();
    }

    /// Confirm an outage of this machine's route, as two no-route samples do.
    async fn go_offline(orch: &Orchestrator) -> cairn_core_base::storage::HostOfflineHold {
        use cairn_core_base::services::host_network::RouteEvidence;
        let now = chrono::Utc::now().timestamp();
        crate::orchestrator::host_network::apply(orch, &RouteEvidence::NoRoute, now).await;
        crate::orchestrator::host_network::apply(orch, &RouteEvidence::NoRoute, now + 2).await;
        orch.host_network
            .offline_hold()
            .expect("the outage is confirmed")
    }

    async fn come_back(orch: &Orchestrator) {
        let now = chrono::Utc::now().timestamp();
        crate::orchestrator::host_network::apply(
            orch,
            &cairn_core_base::services::host_network::RouteEvidence::UsableRoute,
            now,
        )
        .await;
    }

    async fn wait_episode(orch: &Orchestrator, id: &str) -> Option<String> {
        orch.db
            .local
            .query_one(
                "SELECT network_wait_episode_id FROM runtime_admission_requests WHERE request_id=?1",
                (id.to_string(),),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
    }

    /// cairn/8685: while this machine has no route, a launch that needs it
    /// waits queued with its wait recorded, reaching no backend and failing
    /// nothing, while the local launch behind it starts. Recovery starts the
    /// held launch exactly once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_offline_host_holds_hosted_launches_and_recovery_starts_each_once() {
        let (orch, snapshot) = empty_lane_fixture("lane-host-offline.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        queue_launch(&orch, &snapshot, 2, "starting").await;
        needs_network(&orch, "req1").await;
        let (starts, _gate, _backend) = install_gated(&orch, "none", false);
        let hold = go_offline(&orch).await;

        promote_and_settle(&orch);
        promote_and_settle(&orch);
        until_state(&orch, "req2", &["active"]).await;
        assert_eq!(
            starts_of(&starts, "r2"),
            1,
            "local work behind the held launch starts"
        );
        assert_eq!(starts_of(&starts, "r1"), 0, "no backend call while offline");
        assert_eq!(request_state(&orch, "req1").await, ("queued".into(), None));
        assert_eq!(
            wait_episode(&orch, "req1").await,
            Some(hold.episode_id.clone())
        );
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='r1'").await,
            "starting"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j1'").await,
            "running"
        );
        let snapshot = crate::orchestrator::host_network::snapshot(&orch)
            .await
            .unwrap();
        assert_eq!(snapshot.waiting_launches, 1);

        come_back(&orch).await;
        until_state(&orch, "req1", &["active"]).await;
        settle(&orch).await;
        assert_eq!(starts_of(&starts, "r1"), 1, "recovery starts it once");
        assert_eq!(wait_episode(&orch, "req1").await, None);
    }

    /// cairn/8685: a lease granted before the outage reaches the spawn after
    /// it. It goes back to the queue under its own generation, with its wait,
    /// and no failure; passes during the outage leave it queued rather than
    /// spinning; recovery starts it once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lease_that_meets_an_outage_before_its_spawn_returns_to_the_queue() {
        let (orch, snapshot) = empty_lane_fixture("lane-host-offline-race.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        needs_network(&orch, "req1").await;
        let (starts, _gate, _backend) = install_gated(&orch, "none", false);
        let owner = super::private_lease_owner(&orch);
        let now = chrono::Utc::now().timestamp();
        let lease = cairn_core_base::storage::lease_next_admission(
            &orch.db.local,
            "private-runtime",
            "lane",
            &owner,
            now,
            now + 300,
        )
        .await
        .unwrap()
        .expect("leased while online");
        let launch = cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req1")
            .await
            .unwrap()
            .unwrap();
        let hold = go_offline(&orch).await;

        let starter = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            super::start_leased(&starter, super::OrdinaryLease::Private(lease), launch)
        })
        .await
        .unwrap();
        assert_eq!(started, Ok(false));
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                request.state.as_str(),
                request.lease_generation,
                request.failure_detail
            ),
            ("queued", 1, None)
        );
        assert_eq!(wait_episode(&orch, "req1").await, Some(hold.episode_id));
        promote_and_settle(&orch);
        assert_eq!(
            request_state(&orch, "req1").await.0,
            "queued",
            "no requeue spin"
        );
        assert_eq!(starts_of(&starts, "r1"), 0);
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j1'").await,
            "running"
        );

        come_back(&orch).await;
        until_state(&orch, "req1", &["active"]).await;
        settle(&orch).await;
        assert_eq!(starts_of(&starts, "r1"), 1);
    }

    /// cairn/8685: a launch that adds no process (a stateless HTTP session
    /// held for the network) waits durably like any other: queued through the
    /// outage, across a restart's requeue, and started once on recovery with
    /// its original prompt.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_held_launch_that_adds_no_process_survives_restart_and_starts_once() {
        let (orch, snapshot) =
            empty_lane_fixture("lane-host-offline-stateless.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET claim_json='{\"residentProcessUnits\":0,\"logicalStreamUnits\":1,\"requiresNetwork\":true}' WHERE request_id='req1'",
                (),
            )
            .await
            .unwrap();
        let (starts, _gate, _backend) = install_gated(&orch, "none", false);
        go_offline(&orch).await;
        promote_and_settle(&orch);
        assert_eq!(request_state(&orch, "req1").await.0, "queued");
        // A restart's recovery requeues and promotes; still offline, it waits.
        super::recover_on_startup(&orch).await;
        settle(&orch).await;
        assert_eq!(request_state(&orch, "req1").await.0, "queued");
        assert_eq!(starts_of(&starts, "r1"), 0);
        let published = crate::orchestrator::host_network::snapshot(&orch)
            .await
            .unwrap();
        assert_eq!(published.waiting_launches, 1);

        come_back(&orch).await;
        until_state(&orch, "req1", &["active"]).await;
        settle(&orch).await;
        assert_eq!(starts_of(&starts, "r1"), 1);
        assert_eq!(
            text(&orch, "SELECT data FROM events WHERE id='ev1'").await,
            "{\"eventType\":\"user\",\"content\":\"queued 1\",\"isError\":false}",
            "the original input is what it was"
        );
    }

    /// A start that takes minutes (a managed CLI's first install) holds no
    /// pass: the pass that leased it returns, the triggers that land meanwhile
    /// each return at once, the launch queued behind it leases and starts
    /// beside it, and neither launch reaches the backend twice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_slow_start_does_not_delay_the_next_admission_and_never_starts_twice() {
        use crate::execution::jobs::parked_writes::until;
        let limit = std::time::Duration::from_secs(10);
        let (orch, snapshot) = empty_lane_fixture("lane-slow-start.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        let (starts, gate, _backend) = install_gated(&orch, "r1", false);

        let first = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&orch, "lane"))
        };
        until("r1's start reaches the backend", || {
            starts_of(&starts, "r1") == 1
        })
        .await;
        tokio::time::timeout(limit, first)
            .await
            .expect("the pass that leased r1 does not wait for its start")
            .unwrap()
            .unwrap();

        queue_launch(&orch, &snapshot, 2, "starting").await;
        let triggers: Vec<_> = (0..10)
            .map(|_| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    super::promote_private_lane_blocking(&orch, "lane")
                })
            })
            .collect();
        for trigger in triggers {
            tokio::time::timeout(limit, trigger)
                .await
                .expect("a trigger returns while r1 is still starting")
                .unwrap()
                .unwrap();
        }
        until_state(&orch, "req2", &["active"]).await;
        assert_eq!(orch.process_state.has_process("r2"), Some(true));
        let req1 = cairn_core_base::storage::get_admission_request(&orch.db.local, "req1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (req1.state.as_str(), req1.lease_generation),
            ("starting", 1),
            "r1 is still mid-start under its original lease"
        );

        open_gate(&gate);
        settle(&orch).await;
        assert_eq!(request_state(&orch, "req1").await.0, "active");
        assert_eq!(starts_of(&starts, "r1"), 1);
        assert_eq!(starts_of(&starts, "r2"), 1);
        assert!(
            orch.private_lanes
                .enter_pass(super::WORKSPACE, "lane")
                .is_some(),
            "every pass ended and freed the lane"
        );
    }

    /// Two launches of one session whose starts overlap: the second waits on
    /// the job's launch lock while the first is mid-start, then withdraws
    /// rather than start a second process for the session.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn overlapping_starts_for_one_session_reach_the_backend_once() {
        use crate::execution::jobs::parked_writes::until;
        let (orch, snapshot) = empty_lane_fixture("lane-same-session.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        let (starts, gate, _backend) = install_gated(&orch, "r1", false);
        promote_in_background(&orch);
        until("r1's start reaches the backend", || {
            starts_of(&starts, "r1") == 1
        })
        .await;

        // r2 is a second launch of r1's job and session, queued while r1's
        // start holds the job's launch lock.
        queue_launch(&orch, &snapshot, 2, "starting").await;
        orch.db
            .local
            .execute_script(
                "UPDATE runs SET job_id='j1', session_id='s1', run_seq=NULL WHERE id='r2';
                 UPDATE turns SET job_id='j1', session_id='s1', sequence=2 WHERE id='t2';
                 UPDATE prepared_ordinary_launches SET job_id='j1', session_id='s1',
                   session_start_json=replace(session_start_json,'s2','s1') WHERE request_id='req2';",
            )
            .await
            .unwrap();
        promote_in_background(&orch);
        until_state(&orch, "req2", &["leased"]).await;
        assert_eq!(starts_of(&starts, "r2"), 0, "r2 waits behind r1's start");

        open_gate(&gate);
        settle(&orch).await;
        assert_eq!(starts_of(&starts, "r1"), 1);
        assert_eq!(
            starts_of(&starts, "r2"),
            0,
            "the session's second launch never started"
        );
        assert_ne!(orch.process_state.has_process("r2"), Some(true));
        let req2 = request_state(&orch, "req2").await.0;
        assert!(
            !matches!(req2.as_str(), "leased" | "starting" | "active"),
            "r2's lease was closed, not left holding a unit: {req2}"
        );
    }

    /// A start running off the pass is still charged against host memory
    /// through its `leased`/`starting` row, at the unmeasured-claim estimate
    /// when its claim declares none: a lane with no unit ceiling and room for
    /// one more process leases one and holds the rest, however many are
    /// queued.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_start_in_flight_is_charged_so_memory_stops_the_pass_after_it() {
        // 16 GiB keeps a 2 GiB reserve; 3.5 GiB available leaves 1.5 GiB of
        // headroom, room for one unmeasured claim (1 GiB) and not two.
        let gc = Arc::new(crate::agent_process::gc::WarmProcessGC::with_probe(
            6,
            Arc::new(crate::agent_process::memory::StubMemoryProbe::new(Some(
                crate::agent_process::memory::SystemMemory {
                    total: 16 << 30,
                    available: 7 << 29,
                },
            ))),
        ));
        let (orch, _, snapshot) =
            lifecycle_fixture_with_gc("lane-memory-charge.db", Some(gc)).await;
        // The fixture's session is active, so no lease here is the empty
        // lane's, which admits without a memory check.
        hold_cold_active(&orch).await;
        // The fixture's own request holds enqueue sequence 1.
        for n in 2..=4 {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        let (starts, gate, _backend) = install_gated(&orch, "r2", false);

        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            request_state(&orch, "req2").await.0.as_str(),
            "leased" | "starting"
        ));
        for id in ["req3", "req4"] {
            assert_eq!(request_state(&orch, id).await.0, "queued");
        }
        let budget = crate::execution::jobs::private_lane_budgets(&orch)
            .await
            .unwrap()
            .into_iter()
            .find(|budget| budget.lane == "lane")
            .unwrap();
        assert!(
            matches!(
                budget.shortfall,
                Some(cairn_core_base::storage::LaneShortfall::Memory {
                    in_flight_bytes,
                    ..
                }) if in_flight_bytes == 1 << 30
            ),
            "the head waits on the 1 GiB charged to r2's start: {:?}",
            budget.shortfall
        );

        open_gate(&gate);
        settle(&orch).await;
        for run in ["r2", "r3", "r4"] {
            assert!(starts_of(&starts, run) <= 1, "{run} started at most once");
        }
    }

    /// The ramp's critical section covers only the window read, the lease and
    /// the warming registration: a blocked head asks the warm GC for room
    /// with it released, so an eviction never stalls the other lanes' passes.
    #[tokio::test(flavor = "current_thread")]
    async fn a_blocked_head_asks_for_room_outside_the_ramp_section() {
        let (mut orch, _, snapshot) =
            lifecycle_fixture_with_gc("ramp-room-request.db", Some(roomy_gc())).await;
        orch.boot_at = chrono::Utc::now().timestamp();
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        park_cold_warm(&orch).await;
        queue_launch(&orch, &snapshot, 2, "starting").await;

        promote_and_settle(&orch);

        let requests = orch.private_lanes.room_requests();
        assert_eq!(
            requests.first(),
            Some(&true),
            "the blocked head asked for room with the ramp section free: {requests:?}"
        );
        assert_eq!(orch.process_state.has_process("cold"), Some(false));
    }

    /// Without a memory measurement to charge starts against, the lane starts
    /// one launch at a time, and each settling start admits the next with no
    /// other trigger.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_unmeasured_host_starts_one_launch_at_a_time() {
        use crate::execution::jobs::parked_writes::until;
        let unmeasured = Arc::new(crate::agent_process::gc::WarmProcessGC::with_probe(
            6,
            Arc::new(crate::agent_process::memory::StubMemoryProbe::new(None)),
        ));
        let (orch, snapshot) = empty_lane_fixture("lane-unmeasured.db", unmeasured).await;
        for n in 1..=3 {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        let (starts, gate, _backend) = install_gated(&orch, "r1", false);

        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        until("r1's start reaches the backend", || {
            starts_of(&starts, "r1") == 1
        })
        .await;
        for _ in 0..3 {
            let trigger = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::promote_private_lane_blocking(&trigger, "lane")
            })
            .await
            .unwrap()
            .unwrap();
        }
        assert_eq!(request_state(&orch, "req1").await.0, "starting");
        for id in ["req2", "req3"] {
            assert_eq!(request_state(&orch, id).await.0, "queued");
        }
        let budget = crate::execution::jobs::private_lane_budgets(&orch)
            .await
            .unwrap()
            .into_iter()
            .find(|budget| budget.lane == "lane")
            .unwrap();
        assert_eq!(
            budget.shortfall,
            Some(cairn_core_base::storage::LaneShortfall::MemoryUnmeasured {
                in_flight_requests: 1
            })
        );

        open_gate(&gate);
        for id in ["req1", "req2", "req3"] {
            until_state(&orch, id, &["active"]).await;
        }
        settle(&orch).await;
        for run in ["r1", "r2", "r3"] {
            assert_eq!(starts_of(&starts, run), 1, "{run} started once");
        }
    }

    /// A start that hands its lease back at the fresh-pipe floor promotes its
    /// lane again, and that pass must not lease the row straight back into
    /// another handback. It cannot: every claim reads the floor before it
    /// selects anything, the empty lane's exemption included, and refuses a
    /// process-adding launch while the floor is engaged. That refusal is the
    /// bound, not a backoff: one lease taken on a reading the floor overtook,
    /// one handback, then nothing until the floor clears.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_pipe_floor_handback_is_not_leased_again_until_the_floor_clears() {
        use crate::execution::jobs::parked_writes::{
            hold_the_only_write_slot, until, waiting_from,
        };
        let (mut orch, snapshot) = empty_lane_fixture("lane-floor-handback.db", roomy_gc()).await;
        crate::execution::jobs::parked_writes::journal_startup_writes_landed(&orch);
        orch.measure_pipe_floor_for_test();
        queue_launch(&orch, &snapshot, 1, "starting").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        let lease = |orch: &Orchestrator| {
            let db = orch.db.local.clone();
            async move {
                let request = cairn_core_base::storage::get_admission_request(&db, "req1")
                    .await
                    .unwrap()
                    .unwrap();
                (request.state, request.lease_generation)
            }
        };
        let promote = |orch: &Orchestrator| {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::promote_private_lane_blocking(&orch, "lane").unwrap();
                orch.private_lanes.wait_for_passes();
            })
        };

        // The claim reads a healthy floor, then parks; the floor engages
        // before the lease commits, so the start meets the floor.
        let db = orch.db.local.clone();
        let (release, holder) = hold_the_only_write_slot(&db).await;
        let pass = promote(&orch);
        until("the claim parks on a healthy floor reading", || {
            waiting_from(&db, "runtime_admission.rs") == 1
        })
        .await;
        orch.engage_pipe_floor_for_test();
        release.add_permits(1);
        holder.await.unwrap();
        pass.await.unwrap();
        assert_eq!(
            lease(&orch).await,
            ("queued".to_string(), 1),
            "leased once on the overtaken reading, handed back once"
        );

        let writes = db.write_transaction_count();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            db.write_transaction_count(),
            writes,
            "nothing claims while the floor holds and no trigger arrives"
        );
        promote(&orch).await.unwrap();
        assert_eq!(
            lease(&orch).await,
            ("queued".to_string(), 1),
            "a trigger under the floor is refused at the claim"
        );
        assert_eq!(started(&starts), 0);

        orch.clear_pipe_floor_for_test();
        promote(&orch).await.unwrap();
        assert_eq!(lease(&orch).await, ("active".to_string(), 2));
        assert_eq!(started(&starts), 1);
    }

    /// The pass that leased a start no longer runs after it, so the start
    /// itself promotes again when it settles: a start that fails frees its
    /// unit for the launch queued behind it with no other trigger.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_start_that_fails_off_the_pass_promotes_the_launch_behind_it() {
        let (orch, snapshot) = empty_lane_fixture("lane-failed-start.db", roomy_gc()).await;
        set_ceiling(&orch, 1);
        queue_launch(&orch, &snapshot, 1, "starting").await;
        queue_launch(&orch, &snapshot, 2, "starting").await;
        let (starts, gate, _backend) = install_gated(&orch, "r1", true);

        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            request_state(&orch, "req2").await.0,
            "queued",
            "the pass ended with r1 holding the lane's one unit"
        );

        open_gate(&gate);
        wait_until_started(&orch, "r2").await;
        assert_eq!(request_state(&orch, "req1").await.0, "failed");
        assert_eq!(starts_of(&starts, "r1"), 1);
        assert_eq!(starts_of(&starts, "r2"), 1);
        settle(&orch).await;
    }

    /// The claim itself parked in the database, as on 11-08: triggers that
    /// land meanwhile add no claim beside it (one claim waits, however many
    /// fire), and the pass they folded into runs once more and leases what
    /// was enqueued after its own claim was taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_parked_claim_folds_every_trigger_and_its_rerun_leases_what_they_enqueued() {
        use crate::execution::jobs::parked_writes::{
            hold_the_only_write_slot, spawn_write, spawned_writes_waiting, until, waiting_from,
        };
        let (orch, _, snapshot) = lifecycle_fixture("lane-parked-claim.db").await;
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        // req2 is fully prepared but not yet in this lane: moving it in is
        // the enqueue that lands mid-pass.
        queue_launch(&orch, &snapshot, 2, "starting").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET resource_lane='elsewhere' WHERE request_id='req2'",
                (),
            )
            .await
            .unwrap();
        let (starts, _backend) = install_claude_like(&orch);
        let db = orch.db.local.clone();
        let (release, holder) = hold_the_only_write_slot(&db).await;

        let first = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&orch, "lane"))
        };
        until("the pass's claim parks", || {
            waiting_from(&db, "runtime_admission.rs") == 1
        })
        .await;
        let enqueue = spawn_write(
            &db,
            "UPDATE runtime_admission_requests SET resource_lane='lane' WHERE request_id='req2'",
        );
        until("the enqueue waits behind the claim", || {
            spawned_writes_waiting(&db) == 1 && waiting_from(&db, "runtime_admission.rs") == 1
        })
        .await;
        let triggers: Vec<_> = (0..10)
            .map(|_| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    super::promote_private_lane_blocking(&orch, "lane")
                })
            })
            .collect();
        for trigger in triggers {
            trigger.await.unwrap().unwrap();
        }
        assert_eq!(
            waiting_from(&db, "runtime_admission.rs"),
            1,
            "ten triggers against a parked claim add no claim beside it"
        );
        assert_eq!(spawned_writes_waiting(&db), 1, "the enqueue still waits");

        release.add_permits(1);
        holder.await.unwrap();
        enqueue.await.unwrap();
        first.await.unwrap().unwrap();
        settle(&orch).await;
        assert_eq!(started(&starts), 1, "the rerun started the enqueued launch");
        assert_eq!(request_state(&orch, "req2").await.0, "active");
        assert_eq!(waiting_from(&db, "runtime_admission.rs"), 0);
    }

    /// A live session's lease that expired while its renewal was parked still
    /// holds its unit: the lane admits nothing extra, and neither promotion
    /// nor the stale-run reaper re-queues it. Only startup recovery reaps.
    #[tokio::test(flavor = "current_thread")]
    async fn an_expired_lease_of_a_live_session_still_holds_its_unit() {
        let (orch, _, snapshot) = lifecycle_fixture("expired-live-lease.db").await;
        let (starts, _backend) = install_claude_like(&orch);
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET lease_expires_at=1 WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "starting").await;

        promote_and_settle(&orch);
        crate::execution::jobs::promote_private_lanes_for_test(&orch);
        crate::runs::reap::reap_stale_runs(&orch);

        assert_eq!(started(&starts), 0, "no admission past the ceiling");
        assert_eq!(request_state(&orch, "req").await.0, "active");
        assert_eq!(request_state(&orch, "req2").await.0, "queued");
    }

    /// cairn/4758: launches that reach admission while startup recovery runs
    /// (startup's own promotion pass and event-driven passes alike) stay durably
    /// queued, say why at every queue position, survive the stale-run reaper,
    /// and each start exactly once when readiness opens.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_recovery_holds_every_queued_launch_until_readiness_then_starts_each_once() {
        let (mut orch, _, snapshot) = lifecycle_fixture("startup-readiness-hold.db").await;
        orch.startup_readiness = crate::orchestrator::StartupReadiness::pending();
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        for n in 1..=2 {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        let (starts, _backend) = install_claude_like(&orch);

        super::recover_on_startup(&orch).await;
        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(started(&starts), 0, "nothing starts before readiness");
        for n in 1..=2 {
            assert_eq!(request_state(&orch, &format!("req{n}")).await.0, "queued");
            assert_eq!(
                text(&orch, &format!("SELECT state FROM turns WHERE id='t{n}'")).await,
                "pending"
            );
        }
        let reaper = orch.clone();
        tokio::task::spawn_blocking(move || crate::runs::reap::reap_stale_runs(&reaper))
            .await
            .unwrap();
        for n in 1..=2 {
            assert_eq!(
                text(&orch, &format!("SELECT status FROM runs WHERE id='r{n}'")).await,
                "starting",
                "a held launch is a launch in flight, not a run to settle"
            );
        }
        orch.mark_startup_recovery_ready();
        for _ in 0..500 {
            if started(&starts) == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(started(&starts), 2, "readiness drains the held queue");
        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(started(&starts), 2, "each held launch starts once");
    }

    /// The fixture's job `j` and run `cold` with no admission row, before
    /// readiness, with `session_backend` recorded on session `s`, a counting
    /// session backend installed, and an attention delivery on turn `t`.
    async fn held_launch_fixture(
        name: &str,
        session_backend: &str,
    ) -> (
        Orchestrator,
        Arc<std::sync::atomic::AtomicUsize>,
        impl Sized,
    ) {
        let (mut orch, _, _) = lifecycle_fixture(name).await;
        orch.startup_readiness = crate::orchestrator::StartupReadiness::pending();
        orch.db
            .local
            .execute_script(format!(
                "DELETE FROM runtime_admission_requests WHERE request_id='req';
                 UPDATE sessions SET backend='{session_backend}' WHERE id='s';"
            ))
            .await
            .unwrap();
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(CountingBackend(counted.clone())),
        );
        brief(&orch, "cold", "t", "j").await;
        (orch, starts, backend)
    }

    fn stateless_prepared(orch: &Orchestrator) -> super::PreparedJob {
        super::PreparedJob {
            launch_branch: None,
            resume_json: None,
            job_id: "j".into(),
            project_id: "p".into(),
            run_id: "cold".into(),
            session_id: "s".into(),
            session_start: crate::backends::SessionStart::New {
                session_id: "s".into(),
            },
            prompt: "queued hello".into(),
            // A slash-qualified model resolves to OpenRouter, a stateless HTTP
            // backend.
            job_model: Some(crate::models::Model::from("openrouter/auto")),
            agent_config: None,
            artifact_schema_info: None,
            execution_id: Some("e".into()),
            turn_id: "t".into(),
            start_reason: crate::models::TurnStartReason::FollowUp,
            origin: cairn_core_base::storage::LaunchOrigin::Background,
            launch_claim: Some(orch.claim_job_launch("j", "cold")),
        }
    }

    /// Defer an OpenRouter launch of the fixture's run `cold` before readiness,
    /// asserting that it holds its launch claim, that the stale-run reaper
    /// spares it, and that nothing has started.
    async fn defer_stateless_launch(orch: &Orchestrator, starts: &std::sync::atomic::AtomicUsize) {
        let mut prepared = stateless_prepared(orch);
        assert!(
            !super::enqueue_or_start(orch, &mut prepared, None).unwrap(),
            "a deferred launch reports that no process holds its prompt yet"
        );
        drop(prepared);
        assert_held_before_readiness(orch, starts).await;
    }

    /// A launch with no durable row is held by its in-memory claim alone: the
    /// claim is taken, the stale-run reaper spares the run, nothing started.
    async fn assert_held_before_readiness(
        orch: &Orchestrator,
        starts: &std::sync::atomic::AtomicUsize,
    ) {
        assert_eq!(
            orch.claimed_launch_run("j").as_deref(),
            Some("cold"),
            "the deferral keeps the launch claim"
        );
        let reaper = orch.clone();
        tokio::task::spawn_blocking(move || crate::runs::reap::reap_stale_runs(&reaper))
            .await
            .unwrap();
        assert_eq!(
            text(orch, "SELECT status FROM runs WHERE id='cold'").await,
            "starting",
            "the reaper spares a claimed launch"
        );
        assert_eq!(started(starts), 0, "nothing starts before readiness");
    }

    /// Open readiness and wait until the deferred launch registers a process
    /// or settles the withdrawn run and turn, then releases its claim.
    async fn open_readiness_and_await_release(orch: &Orchestrator) {
        orch.mark_startup_recovery_ready();
        for _ in 0..3000 {
            if orch.claimed_launch_run("j").is_none() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("the deferral never released its claim after readiness");
    }

    async fn invalidate_stateless_session(orch: &Orchestrator, noncurrent: bool) {
        let sql = if noncurrent {
            "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('successor','j','openrouter','open',2,2,2);
             UPDATE jobs SET current_session_id='successor' WHERE id='j';"
        } else {
            "UPDATE sessions SET status='closed', terminal_reason='rotated_cache_expiry',
               closed_at=2 WHERE id='s';"
        };
        orch.db.local.execute_script(sql).await.unwrap();
    }

    async fn assert_stateless_withdrawn(
        orch: &Orchestrator,
        starts: &std::sync::atomic::AtomicUsize,
    ) {
        assert_eq!(started(starts), 0, "no provider received the prompt");
        assert_eq!(orch.process_state.has_process("cold"), Some(false));
        assert_eq!(
            text(orch, "SELECT status FROM runs WHERE id='cold'").await,
            "exited"
        );
        assert_eq!(
            text(orch, "SELECT exit_reason FROM runs WHERE id='cold'").await,
            super::LAUNCH_SUPERSEDED_EXIT_REASON
        );
        assert_eq!(
            text(orch, "SELECT state FROM turns WHERE id='t'").await,
            "cancelled"
        );
        assert_eq!(
            text(orch, "SELECT end_reason FROM turns WHERE id='t'").await,
            crate::models::TurnEndReason::LaunchRefused.to_string()
        );
        assert!(delivery_returned(orch, "j", "t").await);
        assert_eq!(
            text(
                orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests"
            )
            .await,
            "0",
            "stateless withdrawal never creates an admission row"
        );
        assert!(orch.claimed_launch_run("j").is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn direct_stateless_session_fence_withdraws_closed_and_noncurrent_launches() {
        for noncurrent in [false, true] {
            for claimed in [false, true] {
                let (orch, starts, _backend) = held_launch_fixture(
                    &format!("direct-stateless-fence-{noncurrent}-{claimed}.db"),
                    "openrouter",
                )
                .await;
                // Initial starts can reach this seam with an unbound pending
                // turn; withdrawal must still cancel that turn, not strand it.
                orch.db
                    .local
                    .execute("UPDATE turns SET run_id=NULL WHERE id='t'", ())
                    .await
                    .unwrap();
                invalidate_stateless_session(&orch, noncurrent).await;
                orch.mark_startup_recovery_ready();
                let mut prepared = stateless_prepared(&orch);
                if !claimed {
                    drop(prepared.launch_claim.take());
                }
                assert!(!super::enqueue_or_start(&orch, &mut prepared, None).unwrap());
                assert!(
                    prepared.launch_claim.is_none(),
                    "withdrawal relinquishes its own claim before recomputing, even while preparation lives"
                );
                assert_stateless_withdrawn(&orch, &starts).await;
                assert_eq!(
                    text(&orch, "SELECT run_id FROM turns WHERE id='t'").await,
                    "cold"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deferred_stateless_session_fence_rechecks_closed_and_noncurrent_after_readiness() {
        for noncurrent in [false, true] {
            let (orch, starts, _backend) = held_launch_fixture(
                &format!("deferred-stateless-fence-{noncurrent}.db"),
                "openrouter",
            )
            .await;
            defer_stateless_launch(&orch, &starts).await;
            invalidate_stateless_session(&orch, noncurrent).await;

            open_readiness_and_await_release(&orch).await;
            assert_stateless_withdrawn(&orch, &starts).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stateless_session_fence_fails_closed_when_durable_session_facts_are_missing() {
        for deferred in [false, true] {
            let (orch, starts, _backend) = held_launch_fixture(
                &format!("stateless-missing-session-facts-{deferred}.db"),
                "openrouter",
            )
            .await;
            if deferred {
                defer_stateless_launch(&orch, &starts).await;
            }
            orch.db
                .local
                .execute("UPDATE runs SET session_id=NULL WHERE id='cold'", ())
                .await
                .unwrap();

            if deferred {
                open_readiness_and_await_release(&orch).await;
            } else {
                orch.mark_startup_recovery_ready();
                let mut prepared = stateless_prepared(&orch);
                assert!(!super::enqueue_or_start(&orch, &mut prepared, None).unwrap());
            }
            assert_stateless_withdrawn(&orch, &starts).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stateless_session_fence_refuses_a_settled_run_or_turn() {
        for deferred in [false, true] {
            for settled_run in [false, true] {
                let (orch, starts, _backend) = held_launch_fixture(
                    &format!("stateless-settled-fence-{deferred}-{settled_run}.db"),
                    "openrouter",
                )
                .await;
                if deferred {
                    defer_stateless_launch(&orch, &starts).await;
                }
                let sql = if settled_run {
                    "UPDATE runs SET status='exited' WHERE id='cold'"
                } else {
                    "UPDATE turns SET state='cancelled',end_reason='launch_refused' WHERE id='t'"
                };
                orch.db.local.execute(sql, ()).await.unwrap();

                if deferred {
                    open_readiness_and_await_release(&orch).await;
                } else {
                    orch.mark_startup_recovery_ready();
                    let mut prepared = stateless_prepared(&orch);
                    assert!(!super::enqueue_or_start(&orch, &mut prepared, None).unwrap());
                    assert!(prepared.launch_claim.is_none());
                }
                assert_eq!(started(&starts), 0);
                assert_eq!(orch.process_state.has_process("cold"), Some(false));
                assert!(delivery_returned(&orch, "j", "t").await);
                assert_eq!(
                    text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
                    "exited"
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests"
                    )
                    .await,
                    "0"
                );
            }
        }
    }

    /// cairn/4758: a stateless launch has no durable admission row, so before
    /// readiness it waits in the background holding its launch claim, which the
    /// stale-run reaper reads as a launch in flight. Readiness starts it once. A
    /// run settled while it waited starts nothing and returns the attention
    /// delivery its turn carried.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stateless_launch_before_readiness_waits_holding_its_claim_then_starts_once() {
        for settle_while_held in [false, true] {
            // The session must already record the provider the launch spawns:
            // `start_agent_session` refuses to start under a session row that
            // names another one.
            let (orch, starts, _backend) = held_launch_fixture(
                &format!("stateless-deferral-{settle_while_held}.db"),
                "openrouter",
            )
            .await;
            defer_stateless_launch(&orch, &starts).await;
            if settle_while_held {
                orch.db
                    .local
                    .execute("UPDATE runs SET status='crashed' WHERE id='cold'", ())
                    .await
                    .unwrap();
            }

            open_readiness_and_await_release(&orch).await;
            if settle_while_held {
                assert_eq!(started(&starts), 0, "a settled run is not started");
                assert!(delivery_returned(&orch, "j", "t").await);
            } else {
                assert_eq!(started(&starts), 1, "readiness starts the launch once");
                assert_eq!(orch.process_state.has_process("cold"), Some(true));
                assert!(!delivery_returned(&orch, "j", "t").await);
            }
        }
    }

    /// cairn/8685 review: a stateless launch deferred during startup, before
    /// the route was reconciled, that finds this machine confirmed offline
    /// when readiness opens is queued durably for the network, not started,
    /// its wait recorded by the write that queues it rather than by a later
    /// lane pass; recovery then starts it once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stateless_launch_deferred_before_an_outage_is_confirmed_waits_durably() {
        let (orch, starts, _backend) =
            held_launch_fixture("stateless-deferral-offline.db", "openrouter").await;
        defer_stateless_launch(&orch, &starts).await;
        go_offline(&orch).await;
        open_readiness_and_await_release(&orch).await;
        assert_eq!(started(&starts), 0, "no provider call while offline");
        let request = format!("ordinary-admission:{}", "cold");
        until_state(&orch, &request, &["queued"]).await;
        assert!(
            wait_episode(&orch, &request).await.is_some(),
            "its wait is recorded"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
            "starting"
        );

        come_back(&orch).await;
        for _ in 0..1_000 {
            if started(&starts) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        settle(&orch).await;
        assert_eq!(started(&starts), 1, "recovery starts it once");
    }

    /// cairn/4758 review: a call with no durable admission row (a stateless
    /// HTTP call, or a Codex call whose app-server pool key is not yet known)
    /// waits for readiness in the background holding its launch claim, which the
    /// stale-run reaper reads as a launch in flight, and starts once after.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_keyless_call_before_readiness_waits_holding_its_claim_then_starts_once() {
        for (model, backend) in [("openrouter/auto", "openrouter"), ("gpt-5", "codex")] {
            let (orch, starts, _backend) =
                held_launch_fixture(&format!("call-deferral-{backend}.db"), backend).await;
            let call = crate::execution::jobs::PreparedCallRun {
                job_id: "j".into(),
                run_id: "cold".into(),
                session_id: "s".into(),
                agent_config: crate::models::AgentConfig {
                    id: "Explore".into(),
                    name: "Explore".into(),
                    description: String::new(),
                    prompt: String::new(),
                    models: Vec::new(),
                    workspace_id: None,
                    project_id: None,
                    created_at: 0,
                    updated_at: 0,
                    skills: None,
                    fence: None,
                    icon: None,
                    selection: None,
                    extras: None,
                },
                selected_model: Some(crate::models::Model::from(model)),
                prompt: "do the thing".into(),
                output_schema: crate::models::OutputSchemaInfo {
                    schema: crate::models::OutputSchema::Preset("return".into()),
                    artifact_name: Some("return".into()),
                    confirm_policy: crate::models::ConfirmPolicy::default(),
                    tool_name: None,
                    description: None,
                },
                execution_id: None,
            };

            crate::execution::jobs::start_call_run(&orch, &call).unwrap();
            assert_held_before_readiness(&orch, &starts).await;
            assert_eq!(
                text(
                    &orch,
                    "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests"
                )
                .await,
                "0",
                "a {backend} call waits without a durable row"
            );

            open_readiness_and_await_release(&orch).await;
            assert_eq!(started(&starts), 1, "readiness starts the {backend} call");
            assert_eq!(orch.process_state.has_process("cold"), Some(true));
            let pass = orch.clone();
            tokio::task::spawn_blocking(move || crate::execution::jobs::promote_call_lanes(&pass))
                .await
                .unwrap();
            assert_eq!(started(&starts), 1, "the {backend} call starts once");
        }
    }

    /// `launches` background launches queued inside this boot's ramp horizon,
    /// with the fixture's own request removed (it holds enqueue sequence 1).
    async fn ramp_fixture(name: &str, launches: u32) -> Orchestrator {
        let (mut orch, _, snapshot) = lifecycle_fixture(name).await;
        orch.boot_at = chrono::Utc::now().timestamp();
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        for n in 1..=launches {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        orch
    }

    fn started(starts: &std::sync::atomic::AtomicUsize) -> usize {
        starts.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_boot_ramp_keeps_four_spawns_warming_and_first_output_admits_the_next() {
        let orch = ramp_fixture("boot-ramp-window.db", 6).await;
        let (starts, _backend) = install_claude_like(&orch);

        promote_and_settle(&orch);
        assert_eq!(started(&starts), 4);
        for n in 5..=6 {
            assert_eq!(request_state(&orch, &format!("req{n}")).await.0, "queued");
        }
        // Held launches stay durably queued, which the reaper reads as a launch
        // in flight rather than a run to settle.
        crate::runs::reap::reap_stale_runs(&orch);
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='r5'").await,
            "starting"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='r6'").await,
            "starting"
        );

        // A spawn past its first output no longer occupies the window, and its
        // slot goes to the next background launch.
        crate::execution::jobs::spawn_produced_first_output(&orch, "r1");
        assert!(!orch.private_lanes.warming_runs().contains("r1"));
        promote_until_started(&orch, "r5").await;
        assert_eq!(started(&starts), 5);
        assert_eq!(request_state(&orch, "req6").await.0, "queued");
        assert_eq!(
            orch.private_lanes.warming_runs(),
            ["r2", "r3", "r4", "r5"]
                .map(String::from)
                .into_iter()
                .collect()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_start_releases_its_boot_ramp_slot() {
        let orch = ramp_fixture("boot-ramp-start-failure.db", 6).await;
        orch.db
            .local
            .execute(
                "UPDATE prepared_ordinary_launches SET agent_config_json='\"not an agent config\"' WHERE request_id='req1'",
                (),
            )
            .await
            .unwrap();
        let (starts, _backend) = install_claude_like(&orch);

        promote_and_settle(&orch);
        assert_eq!(request_state(&orch, "req1").await.0, "failed");
        assert_eq!(started(&starts), 4, "r2 through r5 take the window");
        assert_eq!(orch.process_state.has_process("r5"), Some(true));
        assert_eq!(request_state(&orch, "req6").await.0, "queued");
        assert!(!orch.private_lanes.warming_runs().contains("r1"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_spawn_silent_past_the_warming_timeout_releases_its_slot() {
        let orch = ramp_fixture("boot-ramp-timeout.db", 5).await;
        let (starts, _backend) = install_claude_like(&orch);

        promote_and_settle(&orch);
        assert_eq!(started(&starts), 4);
        orch.private_lanes
            .backdate_warming("r1", super::super::private_lane::BOOT_RAMP_WARMING_TIMEOUT);
        promote_and_settle(&orch);
        assert_eq!(started(&starts), 5);
        assert!(!orch.private_lanes.warming_runs().contains("r1"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_urgent_launch_starts_while_the_boot_ramp_is_full() {
        let (mut orch, _, snapshot) = lifecycle_fixture("boot-ramp-urgent.db").await;
        orch.boot_at = chrono::Utc::now().timestamp();
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        for n in 1..=5 {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        let (starts, _backend) = install_claude_like(&orch);
        promote_and_settle(&orch);
        assert_eq!(started(&starts), 4);

        queue_launch(&orch, &snapshot, 6, "starting").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET priority=1 WHERE request_id='req6'",
                (),
            )
            .await
            .unwrap();
        promote_and_settle(&orch);
        assert_eq!(orch.process_state.has_process("r6"), Some(true));
        assert_eq!(request_state(&orch, "req5").await.0, "queued");
        assert_eq!(
            orch.private_lanes.warming_runs().len(),
            5,
            "an urgent spawn still counts as warming"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn past_the_boot_horizon_no_spawn_window_applies() {
        let mut orch = ramp_fixture("boot-ramp-past-horizon.db", 6).await;
        orch.boot_at = 0;
        let (starts, _backend) = install_claude_like(&orch);
        promote_and_settle(&orch);
        assert_eq!(started(&starts), 6);
        assert!(orch.private_lanes.warming_runs().is_empty());
    }

    /// A watchdog recovery whose successor the ramp holds is not recovered a
    /// second time. A periodic reconcile long after the claim may re-claim the
    /// lease, but it finds the predecessor no longer the job's current target
    /// and closes it without a successor of its own; the held successor stays
    /// queued (its `starting` run also keeps the stranded-job sweep off it) and
    /// starts exactly once when a slot frees.
    #[tokio::test(flavor = "current_thread")]
    async fn a_ramp_held_watchdog_successor_is_not_recovered_again_while_it_waits() {
        let (mut orch, _, snapshot) = lifecycle_fixture("boot-ramp-watchdog-successor.db").await;
        orch.boot_at = chrono::Utc::now().timestamp();
        let (starts, _backend) = install_claude_like(&orch);
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        orch.db.local.execute_script(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req';
             INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at) VALUES
                ('warm-1','private-runtime','lane','ordinary:warm-1','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,2,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('warm-2','private-runtime','lane','ordinary:warm-2','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,3,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('warm-3','private-runtime','lane','ordinary:warm-3','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,4,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('warm-4','private-runtime','lane','ordinary:warm-4','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,5,'active','ordinary-session-promoter',1,9999999999,1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('predecessor-session','j','claude','open',2,1,1);
             INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at)
               VALUES('predecessor','p','i','j','predecessor-session','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('predecessor-turn','predecessor-session','predecessor','j',1,'running','initial',1,1);",
        ).await.unwrap();
        for n in 1..=4 {
            orch.private_lanes.begin_warming(
                &format!("warm-run-{n}"),
                "lane",
                &format!("warm-{n}"),
                false,
            );
        }
        let identity = crate::runs::watchdog_ledger::WatchdogIdentity {
            run_id: "predecessor".into(),
            session_id: "predecessor-session".into(),
            provider_turn_id: "provider-turn".into(),
            generation: "generation".into(),
        };
        crate::runs::watchdog_ledger::arm_watchdog(
            &orch.db.local,
            crate::runs::watchdog_ledger::NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot".into(),
                phase: crate::runs::watchdog_ledger::WatchdogPhase::ProviderProgress,
                phase_deadline_at: 2,
                now: 1,
            },
            "provider silence".into(),
        )
        .await
        .unwrap();
        assert!(crate::runs::watchdog_ledger::claim_watchdog_recovery(
            &orch.db.local,
            &identity,
            3,
        )
        .await
        .unwrap());
        assert!(
            crate::runs::watchdog_ledger::record_pending_recovery_successor(
                &orch.db.local,
                &identity,
                3,
                "cold",
                "t",
            )
            .await
            .unwrap()
        );

        promote_and_settle(&orch);
        assert_eq!(started(&starts), 0);
        assert_eq!(request_state(&orch, "req").await.0, "queued");

        let report = crate::runs::watchdog_reconciler::reconcile_watchdog_leases(
            &orch.db.local,
            crate::runs::watchdog_reconciler::ReconcileScope::Periodic,
            chrono::Utc::now().timestamp() + 3_600,
            crate::runs::watchdog_reconciler::DEFAULT_HEARTBEAT_GRACE_SECS,
            &orch,
        )
        .await
        .unwrap();
        assert_eq!(report.recovery_failed, 0, "{report:?}");
        assert_eq!(started(&starts), 0);
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM runs WHERE job_id='j'"
            )
            .await,
            "2",
            "no second successor run"
        );
        assert_eq!(request_state(&orch, "req").await.0, "queued");

        orch.private_lanes
            .release_warming("warm-run-1", "first_output");
        promote_until_started(&orch, "cold").await;
        assert_eq!(started(&starts), 1);
        let lease = crate::runs::watchdog_ledger::get_watchdog_lease(
            &orch.db.local,
            "predecessor",
            "predecessor-session",
            "provider-turn",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            lease.state,
            crate::runs::watchdog_ledger::WatchdogLeaseState::Terminalized
        );
    }

    #[test]
    fn prepared_human_metadata_does_not_erase_rehydrated_credentials() {
        let mut identity = cairn_core_base::identity::UserIdentity {
            user_id: "credential-owner".into(),
            email: "credential@example.com".into(),
            name: "Credential Owner".into(),
            claude_auth: Some(crate::credentials::ClaudeAuth::ApiKey(
                "anthropic-secret".into(),
            )),
            codex_auth: Some(crate::credentials::CodexAuth::ApiKey(
                "openai-secret".into(),
            )),
            github_token: Some("github-secret".into()),
        };

        apply_prepared_identity_metadata(
            &mut identity,
            cairn_core_base::storage::PreparedUserIdentity {
                user_id: "request-user".into(),
                email: "request@example.com".into(),
                name: "Request User".into(),
            },
        );

        assert_eq!(identity.user_id, "request-user");
        assert_eq!(identity.email, "request@example.com");
        assert_eq!(identity.name, "Request User");
        assert!(matches!(
            identity.claude_auth,
            Some(crate::credentials::ClaudeAuth::ApiKey(ref token)) if token == "anthropic-secret"
        ));
        assert!(matches!(
            identity.codex_auth,
            Some(crate::credentials::CodexAuth::ApiKey(ref token)) if token == "openai-secret"
        ));
        assert_eq!(identity.github_token.as_deref(), Some("github-secret"));
    }

    /// cairn/5700: a deferred stateless start that fails after readiness settles
    /// the launch as a failed promoted start does (the run crashed as
    /// `session_start_failed`, its turn failed, the attention delivery
    /// returned) before it releases its claim. Nothing is lost silently.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_deferred_stateless_start_that_fails_settles_its_run_and_returns_its_delivery() {
        // The session still records Claude, so the authoritative-backend guard
        // in `start_agent_session` refuses the OpenRouter start.
        let (orch, starts, _backend) =
            held_launch_fixture("stateless-deferral-start-fails.db", "claude").await;
        defer_stateless_launch(&orch, &starts).await;

        open_readiness_and_await_release(&orch).await;
        assert_eq!(started(&starts), 0, "the refused start reached no backend");
        let run = orch
            .db
            .local
            .query_opt(
                "SELECT status, exit_reason, error_message FROM runs WHERE id='cold'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (run.0.as_str(), run.1.as_deref()),
            ("crashed", Some("session_start_failed"))
        );
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t'").await,
            "failed"
        );
        assert!(delivery_returned(&orch, "j", "t").await);
        assert_eq!(
            orch.process_state.has_process("cold"),
            Some(false),
            "no process is left registered"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deferred_operator_delivery_refusal_is_recorded_on_the_cold_turn() {
        let (orch, starts, backend) =
            held_launch_fixture("stateless-deferred-open-refused.db", "openrouter").await;
        drop(backend);
        let reason = "deferred open refused this prompt";
        let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let receipts = receipt_reads.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || {
                Box::new(RegisterThenFailBackend {
                    reason,
                    receipt_reads: receipts.clone(),
                })
            },
        );
        defer_stateless_launch(&orch, &starts).await;
        open_readiness_and_await_release(&orch).await;
        super::super::lifecycle::testing::assert_exact_delivery_refusal(&orch, "cold", "t", reason)
            .await;
        assert_eq!(started(&receipt_reads), 0);
        assert!(delivery_returned(&orch, "j", "t").await);
        assert_eq!(orch.process_state.has_process("cold"), Some(false));
    }

    /// How a [`CutOffBackend`] start of one run fails.
    #[derive(Clone, Copy)]
    enum Cutoff {
        /// A handshake request timed out before any input; `reaped` is
        /// whether the driver proved the process it started gone.
        BeforeInput { reaped: bool },
        /// The same timeout text, after the input was handed over.
        AfterInput,
        /// A refusal during the handshake (signed out, say).
        Refused,
    }

    /// Each start's run, prompt, and session start (`new:<id>` or
    /// `resume:<conversation>`).
    type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

    /// A backend that marks its handshake and input boundary where the real
    /// drivers do, fails the runs it is told to once each, and records every
    /// start.
    struct CutOffBackend {
        cut: Arc<Mutex<std::collections::HashMap<String, Cutoff>>>,
        seen: Seen,
    }

    const CUT_OFF_TIMEOUT: &str = "Antigravity ACP `session/new` timed out after 30s";

    impl AgentBackend for CutOffBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &crate::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            let run_id = config.run_id.clone();
            let start = match &config.session_start {
                crate::backends::SessionStart::New { session_id } => format!("new:{session_id}"),
                crate::backends::SessionStart::Resume { backend_id, .. } => {
                    format!("resume:{backend_id}")
                }
                _ => "other".to_string(),
            };
            self.seen
                .lock()
                .unwrap()
                .push((run_id.clone(), config.prompt.clone(), start));
            orch.start_attempts.handshake_began(&run_id);
            let cut = self.cut.lock().unwrap().remove(&run_id);
            match cut {
                Some(Cutoff::BeforeInput { reaped }) => {
                    orch.start_attempts.handshake_timed_out(&run_id, reaped);
                    return Err(CUT_OFF_TIMEOUT.into());
                }
                Some(Cutoff::AfterInput) => {
                    orch.start_attempts.delivering_input(&run_id);
                    return Err(CUT_OFF_TIMEOUT.into());
                }
                Some(Cutoff::Refused) => return Err("Antigravity is signed out".into()),
                None => {}
            }
            orch.start_attempts.delivering_input(&run_id);
            orch.process_state
                .register_process(
                    run_id.clone(),
                    crate::agent_process::process::RunHandle::test_handle(
                        Some(config.session_start.session_id()),
                        None,
                    ),
                )
                .map_err(|error| error.to_string())?;
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    fn install_cut_off(orch: &Orchestrator, cuts: &[(&str, Cutoff)]) -> (Seen, impl Sized) {
        let cut = Arc::new(Mutex::new(
            cuts.iter()
                .map(|(run, cutoff)| (run.to_string(), *cutoff))
                .collect::<std::collections::HashMap<_, _>>(),
        ));
        let seen = Seen::default();
        let (held, recorded) = (cut.clone(), seen.clone());
        let backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            orch,
            move || {
                Box::new(CutOffBackend {
                    cut: held.clone(),
                    seen: recorded.clone(),
                })
            },
        );
        (seen, backend)
    }

    /// A run's status, exit reason and recorded start phase.
    async fn run_end(orch: &Orchestrator, run: &str) -> (String, Option<String>, Option<String>) {
        orch.db
            .local
            .query_one(
                "SELECT status, exit_reason, start_phase FROM runs WHERE id=?1",
                (run.to_string(),),
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap()
    }

    /// The successor launched for `predecessor`'s cut-off start.
    async fn successor_of(orch: &Orchestrator, predecessor: &str) -> Option<String> {
        orch.db
            .local
            .query_opt(
                "SELECT successor_run_id FROM host_offline_relaunches WHERE predecessor_run_id=?1 AND state='launched'",
                (predecessor.to_string(),),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    async fn runs_of(orch: &Orchestrator, job: &str) -> String {
        text(
            orch,
            &format!("SELECT CAST(COUNT(*) AS TEXT) FROM runs WHERE job_id='{job}'"),
        )
        .await
    }

    async fn provider_holds(orch: &Orchestrator) -> String {
        text(
            orch,
            "SELECT CAST(COUNT(*) AS TEXT) FROM provider_limit_holds",
        )
        .await
    }

    /// A delivered first-turn prompt's input, after its clock header. The
    /// header is stamped when the input reaches the model, so a replay after
    /// an outage carries a new one; the input beneath it is what must match.
    fn delivered_body(prompt: &str) -> &str {
        let (header, body) = prompt
            .split_once("\n\n")
            .unwrap_or_else(|| panic!("no clock header on {prompt:?}"));
        let zone = format!(" ({}, UTC", crate::clock::host().timezone_name());
        assert!(
            header.starts_with('[')
                && header.ends_with(']')
                && !header.contains('\n')
                && header.contains(&zone),
            "a well-formed clock header: {header:?}"
        );
        body
    }

    /// Promote until `run` has left `starting`.
    async fn promote_until_settled(orch: &Orchestrator, run: &str) {
        for _ in 0..200 {
            let promoting = orch.clone();
            tokio::task::spawn_blocking(move || promote_and_settle(&promoting))
                .await
                .unwrap();
            if run_end(orch, run).await.0 != "starting" {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("{run} never settled");
    }

    /// cairn/8733: a start whose handshake times out before its input while
    /// this machine has no route ends `host_offline`, not failed. Its turn
    /// stays pending on one successor, which waits for the route and then
    /// sends the same input once, on a new conversation as the failed New
    /// would have. No provider hold is armed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_start_cut_off_by_an_outage_waits_and_its_successor_replays_it_once() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-cut-off.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        let (seen, _backend) =
            install_cut_off(&orch, &[("r1", Cutoff::BeforeInput { reaped: true })]);
        let hold = go_offline(&orch).await;
        promote_until_settled(&orch, "r1").await;

        assert_eq!(
            run_end(&orch, "r1").await,
            (
                "exited".into(),
                Some("host_offline".into()),
                Some("handshake".into())
            )
        );
        let successor = successor_of(&orch, "r1")
            .await
            .expect("one successor is owed and launched");
        assert_eq!(
            text(
                &orch,
                "SELECT state || ':' || run_id FROM turns WHERE id='t1'"
            )
            .await,
            format!("pending:{successor}"),
            "the turn and its input moved to the successor"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j1'").await,
            "running"
        );
        let request = format!("ordinary-admission:{successor}");
        assert_eq!(request_state(&orch, &request).await.0, "queued");
        assert_eq!(
            wait_episode(&orch, &request).await,
            Some(hold.episode_id.clone()),
            "the successor waits for the route like any held launch"
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "nothing starts while offline"
        );
        assert_eq!(
            orch.process_state.has_process("r1"),
            Some(false),
            "no output of the cut-off start has a process to land through"
        );

        come_back(&orch).await;
        until_state(&orch, &request, &["active"]).await;
        settle(&orch).await;
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2, "the successor started once: {seen:?}");
        assert_eq!(seen[1].0, successor);
        assert_eq!(
            delivered_body(&seen[1].1),
            delivered_body(&seen[0].1),
            "the same input, sent once"
        );
        assert_eq!(seen[1].2, "new:s1", "a failed New opens a new conversation");
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t1'").await,
            "running"
        );
        assert_eq!(provider_holds(&orch).await, "0");
    }

    /// cairn/8733: the outage takes a failure only when the start ended in its
    /// handshake on a timeout, with its process reaped, and a confirmed outage
    /// overlapped it. Online (an outage long over), after the input, with the
    /// process unproven gone, or on a refusal, the start fails as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn only_a_reaped_timeout_before_input_during_an_outage_is_the_hosts() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-attribution.db", roomy_gc()).await;
        cairn_core_base::storage::host_network::begin_host_network_episode(
            &orch.db.local,
            "past",
            cairn_core_base::services::host_network::LOCAL_HOST,
            100,
            "no_route",
        )
        .await
        .unwrap();
        cairn_core_base::storage::host_network::end_host_network_episode(
            &orch.db.local,
            "past",
            200,
            "route",
        )
        .await
        .unwrap();
        let (_seen, _backend) = install_cut_off(
            &orch,
            &[
                ("r1", Cutoff::BeforeInput { reaped: true }),
                ("r2", Cutoff::AfterInput),
                ("r3", Cutoff::BeforeInput { reaped: false }),
                ("r4", Cutoff::Refused),
            ],
        );
        queue_launch(&orch, &snapshot, 1, "starting").await;
        promote_until_settled(&orch, "r1").await;

        go_offline(&orch).await;
        for n in 2..=4 {
            queue_launch(&orch, &snapshot, n, "starting").await;
            promote_until_settled(&orch, &format!("r{n}")).await;
        }
        for (run, phase) in [
            ("r1", "handshake"),
            ("r2", "input_delivery"),
            ("r3", "handshake"),
            ("r4", "handshake"),
        ] {
            assert_eq!(
                run_end(&orch, run).await,
                (
                    "crashed".into(),
                    Some("session_start_failed".into()),
                    Some(phase.into())
                ),
                "{run}"
            );
            assert_eq!(
                text(
                    &orch,
                    &format!("SELECT state FROM turns WHERE run_id='{run}'")
                )
                .await,
                "failed",
                "{run}"
            );
        }
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM host_offline_relaunches"
            )
            .await,
            "0"
        );
    }

    /// cairn/8733: the debt is what launches the successor, once. Duplicate
    /// wakes and promoter passes find it already launched. A debt left owed
    /// (by a restart, or by a launch that failed and rolled its claim back) is
    /// launched by the next promoter pass, with no restart, exactly once; one
    /// whose turn was settled first launches nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_owed_successor_launches_once_and_never_after_its_turn_settled() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-owed.db", roomy_gc()).await;
        let (_seen, _backend) =
            install_cut_off(&orch, &[("r1", Cutoff::BeforeInput { reaped: true })]);
        let hold = go_offline(&orch).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        promote_until_settled(&orch, "r1").await;
        assert!(successor_of(&orch, "r1").await.is_some());

        let attempt = crate::backends::start_attempt::StartAttempt {
            phase: crate::backends::start_attempt::StartPhase::Handshake,
            handshake_started_at: Some(chrono::Utc::now().timestamp()),
            handshake_timeout_reaped: Some(true),
        };
        let mut owed = Vec::new();
        for n in [2, 3] {
            let launch = queue_launch_with(
                &orch,
                &snapshot,
                n,
                "starting",
                cairn_core_base::storage::PreparedSessionStart::New {
                    session_id: format!("s{n}"),
                },
                None,
            )
            .await;
            owed.push(launch);
        }
        // Run 3's turn is stopped after its debt is written, before anything
        // launched it.
        let (debtor, episode) = (orch.clone(), hold.episode_id.clone());
        tokio::task::spawn_blocking(move || {
            for launch in &owed {
                assert!(super::host_offline::owe_successor(
                    &debtor,
                    launch,
                    &episode,
                    CUT_OFF_TIMEOUT,
                    &attempt
                )
                .unwrap());
            }
        })
        .await
        .unwrap();
        orch.db
            .local
            .execute("UPDATE turns SET state='cancelled' WHERE id='t3'", ())
            .await
            .unwrap();

        let recovering = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::host_offline::launch_owed_successor(&recovering, "r1");
            crate::execution::jobs::promote_private_lanes_for_test(&recovering);
            crate::execution::jobs::promote_private_lanes_for_test(&recovering);
        })
        .await
        .unwrap();
        assert_eq!(runs_of(&orch, "j1").await, "2", "one successor for r1");
        assert!(successor_of(&orch, "r2").await.is_some());
        assert_eq!(runs_of(&orch, "j2").await, "2", "one successor for r2");
        assert_eq!(
            text(
                &orch,
                "SELECT state FROM host_offline_relaunches WHERE predecessor_run_id='r3'"
            )
            .await,
            "abandoned"
        );
        assert_eq!(runs_of(&orch, "j3").await, "1", "nothing launched for r3");
    }

    /// cairn/8733: a debt whose stored launch no longer restores (its JSON, or
    /// its agent config) is settled `failed` and its turn fails as an ordinary
    /// failed start's does, its attention returned, with no successor run left
    /// `starting`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_owed_launch_that_no_longer_restores_fails_its_turn() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-unrestorable.db", roomy_gc()).await;
        let hold = go_offline(&orch).await;
        let attempt = crate::backends::start_attempt::StartAttempt {
            phase: crate::backends::start_attempt::StartPhase::Handshake,
            handshake_started_at: Some(chrono::Utc::now().timestamp()),
            handshake_timeout_reaped: Some(true),
        };
        let mut owed = Vec::new();
        for n in [1, 2] {
            owed.push(
                queue_launch_with(
                    &orch,
                    &snapshot,
                    n,
                    "starting",
                    cairn_core_base::storage::PreparedSessionStart::New {
                        session_id: format!("s{n}"),
                    },
                    None,
                )
                .await,
            );
            brief(&orch, &format!("r{n}"), &format!("t{n}"), &format!("j{n}")).await;
        }
        let (debtor, episode) = (orch.clone(), hold.episode_id.clone());
        tokio::task::spawn_blocking(move || {
            for launch in &owed {
                assert!(super::host_offline::owe_successor(
                    &debtor,
                    launch,
                    &episode,
                    CUT_OFF_TIMEOUT,
                    &attempt
                )
                .unwrap());
            }
        })
        .await
        .unwrap();
        orch.db
            .local
            .execute_script(
                "UPDATE host_offline_relaunches SET launch_json='not json' WHERE predecessor_run_id='r1';
                 UPDATE host_offline_relaunches SET launch_json=json_set(launch_json,'$.agent_config','no agent') WHERE predecessor_run_id='r2';",
            )
            .await
            .unwrap();

        let passing = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::execution::jobs::promote_private_lanes_for_test(&passing);
        })
        .await
        .unwrap();
        for n in [1, 2] {
            assert_eq!(
                text(
                    &orch,
                    &format!("SELECT state || ':' || (failure LIKE '%no longer restores%') FROM host_offline_relaunches WHERE predecessor_run_id='r{n}'")
                )
                .await,
                "failed:1",
                "r{n}"
            );
            assert_eq!(
                text(&orch, &format!("SELECT state FROM turns WHERE id='t{n}'")).await,
                "failed",
                "r{n}"
            );
            assert_eq!(
                runs_of(&orch, &format!("j{n}")).await,
                "1",
                "no successor run for r{n}"
            );
            assert!(
                delivery_returned(&orch, &format!("j{n}"), &format!("t{n}")).await,
                "r{n}'s attention goes back to its queue"
            );
        }
    }

    /// cairn/8733: a cut-off Resume resumes the conversation Cairn persisted,
    /// on an account routing resolves for it rather than one copied from the
    /// predecessor's launch (which carried none), and an outage with a usage
    /// probe failing in it leaves account health, usage windows and holds as
    /// they were.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cut_off_resume_resumes_its_conversation_and_touches_no_provider_state() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-resume.db", roomy_gc()).await;
        std::fs::create_dir_all(&orch.config_dir).unwrap();
        let account = orch
            .add_account(
                crate::credentials::ApiProvider::Anthropic,
                "Claude".to_string(),
                crate::credentials::ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap();
        let windows = vec![cairn_models::types::usage::ProviderUsageWindow {
            id: "weekly".to_string(),
            label: "Current week".to_string(),
            scope: cairn_models::types::usage::ProviderUsageScope::Weekly,
            scope_target: None,
            used_percent: 20.0,
            remaining_percent: 80.0,
            resets_at: Some(i64::MAX),
            reset_at_text: None,
            window_duration_mins: None,
        }];
        orch.record_account_health(&account.id, windows.clone(), None)
            .unwrap();
        let health = |orch: &Orchestrator| {
            orch.get_credential_store()
                .unwrap()
                .accounts
                .into_iter()
                .find(|candidate| candidate.id == account.id)
                .unwrap()
                .health
                .unwrap()
        };
        let before = health(&orch);

        queue_launch_with(
            &orch,
            &snapshot,
            1,
            "starting",
            cairn_core_base::storage::PreparedSessionStart::Resume {
                session_id: "s1".into(),
                backend_id: "conv-1".into(),
            },
            None,
        )
        .await;
        let (seen, _backend) =
            install_cut_off(&orch, &[("r1", Cutoff::BeforeInput { reaped: true })]);
        go_offline(&orch).await;
        promote_until_settled(&orch, "r1").await;
        orch.apply_captured_account_usage(
            &account.id,
            cairn_models::types::usage::ProviderUsageSnapshot::error(
                "claude",
                "claude_usage_oauth",
                "error sending request: network is unreachable",
                None,
            ),
        )
        .unwrap();

        let successor = successor_of(&orch, "r1").await.expect("a successor");
        let (start, account_pin) = orch
            .db
            .local
            .query_one(
                "SELECT session_start_json, provider_account_id FROM prepared_ordinary_launches WHERE run_id=?1",
                (successor.clone(),),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert!(start.contains("conv-1"), "{start}");
        assert_eq!(
            account_pin.as_deref(),
            Some(account.id.as_str()),
            "the successor's account is resolved by routing, not copied"
        );
        let after = health(&orch);
        assert_eq!(after.windows, before.windows);
        assert_eq!(after.blocked_until, before.blocked_until);
        assert!(after.held.is_none());
        assert_eq!(provider_holds(&orch).await, "0");

        come_back(&orch).await;
        until_state(
            &orch,
            &format!("ordinary-admission:{successor}"),
            &["active"],
        )
        .await;
        settle(&orch).await;
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert_eq!(
            seen[1].2, "resume:conv-1",
            "a failed Resume resumes the same conversation"
        );
    }

    fn codex_subscription(account: Option<&str>) -> String {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine;
        let exp = chrono::Utc::now().timestamp() + 3600;
        let mut tokens = serde_json::json!({
            "id_token": "id-live",
            "access_token": format!(
                "e30.{}.at-live",
                URL_SAFE_NO_PAD.encode(serde_json::json!({ "exp": exp }).to_string())
            ),
        });
        if let Some(account) = account {
            tokens["account_id"] = account.into();
        }
        serde_json::json!({ "tokens": tokens }).to_string()
    }

    async fn codex_route_fixture(name: &str, token: &str) -> Orchestrator {
        let (mut orch, _, _) = lifecycle_fixture(name).await;
        orch.startup_readiness = crate::orchestrator::StartupReadiness::pending();
        orch.db
            .local
            .execute_script(
                "DELETE FROM runtime_admission_requests WHERE request_id='req';
                 UPDATE sessions SET backend='codex' WHERE id='s';",
            )
            .await
            .unwrap();
        std::fs::create_dir_all(&orch.config_dir).unwrap();
        orch.add_account(
            crate::credentials::ApiProvider::OpenAI,
            "Codex subscription".into(),
            crate::credentials::ProviderAuth::OAuthToken {
                value: token.to_string(),
            },
            None,
        )
        .unwrap();
        orch
    }

    async fn enqueue_codex(orch: &Orchestrator) {
        let orch = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            let mut prepared = super::PreparedJob {
                launch_branch: None,
                resume_json: None,
                job_id: "j".into(),
                project_id: "p".into(),
                run_id: "cold".into(),
                session_id: "s".into(),
                session_start: crate::backends::SessionStart::New {
                    session_id: "s".into(),
                },
                prompt: "queued hello".into(),
                job_model: Some(crate::models::Model::from("gpt-5.4")),
                agent_config: None,
                artifact_schema_info: None,
                execution_id: Some("e".into()),
                turn_id: "t".into(),
                start_reason: crate::models::TurnStartReason::FollowUp,
                origin: cairn_core_base::storage::LaunchOrigin::Background,
                launch_claim: Some(orch.claim_job_launch("j", "cold")),
            };
            super::enqueue_or_start(&orch, &mut prepared, None)
        })
        .await
        .unwrap()
        .unwrap();
        assert!(!started, "a Codex launch is queued, not started inline");
    }

    #[derive(Debug, PartialEq)]
    struct RecordedRoute {
        route: Option<String>,
        reason: Option<String>,
        codex: bool,
        key: Option<String>,
        claim_key: Option<String>,
        state: String,
        enqueue_seq: i64,
    }

    async fn recorded_route(orch: &Orchestrator) -> RecordedRoute {
        orch.db
            .local
            .query_opt(
                "SELECT l.route, l.pool_ineligible_reason,
                        json_extract(l.runtime_capability_json,'$.provider')='codex',
                        json_extract(l.runtime_capability_json,'$.claim.serverInstanceKey'),
                        COALESCE(json_extract(r.claim_json,'$.serverInstanceKey'),
                                 json_extract(r.claim_json,'$.server_instance_key')),
                        r.state, r.enqueue_seq
                   FROM prepared_ordinary_launches l
                   JOIN runtime_admission_requests r ON r.request_id=l.request_id
                  WHERE l.run_id='cold'",
                (),
                |row| {
                    Ok(RecordedRoute {
                        route: row.opt_text(0)?,
                        reason: row.opt_text(1)?,
                        codex: row.i64(2)? == 1,
                        key: row.opt_text(3)?,
                        claim_key: row.opt_text(4)?,
                        state: row.text(5)?,
                        enqueue_seq: row.i64(6)?,
                    })
                },
            )
            .await
            .unwrap()
            .expect("run cold has an admitted launch")
    }

    async fn lease_and_start_cold(orch: &Orchestrator) -> bool {
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests
                    SET state='leased', lease_owner='ordinary-session-promoter',
                        lease_generation=lease_generation+1, lease_expires_at=9999999999
                  WHERE launch_key='ordinary:cold' AND state='queued'",
                (),
            )
            .await
            .unwrap();
        let request_id = text(
            orch,
            "SELECT request_id FROM runtime_admission_requests WHERE launch_key='ordinary:cold'",
        )
        .await;
        let lease = cairn_core_base::storage::get_admission_request(&orch.db.local, &request_id)
            .await
            .unwrap()
            .unwrap();
        let snapshot =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, &request_id)
                .await
                .unwrap()
                .unwrap();
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::start_leased_for_test(&orch, lease, snapshot, None)
        })
        .await
        .unwrap()
        .unwrap()
    }

    fn codex_pool_key(orch: &Orchestrator, token: &str) -> String {
        crate::backends::codex::placement::pool_key(
            orch,
            &crate::credentials::CodexAuth::OAuthToken(token.to_string()),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_codex_launch_on_a_named_account_with_a_live_socket_is_admitted_pooled() {
        let token = codex_subscription(Some("chatgpt-pool"));
        let orch = codex_route_fixture("codex-route-pooled.db", &token).await;
        orch.run_bearers.mark_callback_socket_live();

        enqueue_codex(&orch).await;

        let key = codex_pool_key(&orch, &token);
        assert_eq!(
            recorded_route(&orch).await,
            RecordedRoute {
                route: Some("pooled".into()),
                reason: None,
                codex: true,
                key: Some(key.clone()),
                claim_key: Some(key),
                state: "queued".into(),
                enqueue_seq: 1,
            }
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_codex_launch_that_cannot_pool_is_admitted_dedicated_with_its_reason() {
        for (name, account, socket_live, host, reason) in [
            (
                "codex-route-no-socket.db",
                Some("chatgpt-pool"),
                false,
                None,
                "no_lineage_socket",
            ),
            (
                "codex-route-unknown-auth.db",
                None,
                true,
                None,
                "unknown_auth",
            ),
            (
                "codex-route-windows.db",
                Some("chatgpt-pool"),
                true,
                Some((false, true)),
                "windows",
            ),
            (
                "codex-route-executor.db",
                Some("chatgpt-pool"),
                true,
                Some((true, false)),
                "executor_placed",
            ),
        ] {
            let orch = codex_route_fixture(name, &codex_subscription(account)).await;
            if socket_live {
                orch.run_bearers.mark_callback_socket_live();
            }
            let _host = host.map(|(unix, runner_resident)| {
                crate::backends::codex::placement::test_host::set(&orch, unix, runner_resident)
            });

            enqueue_codex(&orch).await;

            assert_eq!(
                recorded_route(&orch).await,
                RecordedRoute {
                    route: Some("dedicated".into()),
                    reason: Some(reason.into()),
                    codex: true,
                    key: None,
                    claim_key: None,
                    state: "queued".into(),
                    enqueue_seq: 1,
                },
                "{reason}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_readmitted_codex_launch_records_each_new_route_in_its_place() {
        let token = codex_subscription(Some("chatgpt-pool"));
        let mut orch = codex_route_fixture("codex-route-readmitted.db", &token).await;
        orch.run_bearers.mark_callback_socket_live();
        enqueue_codex(&orch).await;
        let key = codex_pool_key(&orch, &token);
        let admitted = recorded_route(&orch).await;
        assert_eq!(admitted.route.as_deref(), Some("pooled"));
        assert_eq!(admitted.key.as_deref(), Some(key.as_str()));

        orch.run_bearers = Arc::new(crate::callback::run_bearer::RunBearerBook::default());
        assert!(!lease_and_start_cold(&orch).await, "nothing started");
        assert_eq!(
            recorded_route(&orch).await,
            RecordedRoute {
                route: Some("dedicated".into()),
                reason: Some("no_lineage_socket".into()),
                codex: true,
                key: None,
                claim_key: None,
                state: "queued".into(),
                enqueue_seq: admitted.enqueue_seq,
            },
            "re-admitted dedicated in its place"
        );

        orch.run_bearers.mark_callback_socket_live();
        assert!(!lease_and_start_cold(&orch).await, "nothing started");
        assert_eq!(
            recorded_route(&orch).await,
            RecordedRoute {
                route: Some("pooled".into()),
                reason: None,
                codex: true,
                key: Some(key.clone()),
                claim_key: Some(key),
                state: "queued".into(),
                enqueue_seq: admitted.enqueue_seq,
            },
            "re-admitted pooled in its place"
        );
        assert_ne!(
            orch.process_state.has_process("cold"),
            Some(true),
            "a re-admission starts nothing"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_readmission_racing_the_enqueue_keeps_its_route() {
        let token = codex_subscription(Some("chatgpt-pool"));
        let orch = codex_route_fixture("codex-route-race.db", &token).await;
        orch.run_bearers.mark_callback_socket_live();
        exclusive_ddl(&orch, "CREATE TABLE first_route(route TEXT, reason TEXT)").await;
        exclusive_ddl(
            &orch,
            "CREATE TRIGGER readmit_on_publish AFTER INSERT ON prepared_ordinary_launches
             BEGIN
               INSERT INTO first_route(route, reason)
                 VALUES (NEW.route, NEW.pool_ineligible_reason);
               UPDATE prepared_ordinary_launches
                  SET route='dedicated', pool_ineligible_reason='no_lineage_socket'
                WHERE request_id=NEW.request_id;
             END",
        )
        .await;

        enqueue_codex(&orch).await;

        let recorded = recorded_route(&orch).await;
        assert_eq!(
            (recorded.route.as_deref(), recorded.reason.as_deref()),
            (Some("dedicated"), Some("no_lineage_socket")),
            "the re-admission's route stands"
        );
        assert!(recorded.codex);
        assert_eq!(
            text(
                &orch,
                "SELECT group_concat(COALESCE(route,'NULL') || '/' || COALESCE(reason,'NULL'))
                   FROM first_route"
            )
            .await,
            "pooled/NULL",
            "the row exists only with its route"
        );
    }

    #[derive(Clone)]
    struct SeenStart {
        identity: Option<cairn_core_base::identity::UserIdentity>,
        session_start: String,
    }

    type SeenIdentities = Arc<std::sync::Mutex<Vec<SeenStart>>>;

    struct IdentityBackend {
        name: &'static str,
        seen: SeenIdentities,
    }

    impl AgentBackend for IdentityBackend {
        fn name(&self) -> &str {
            self.name
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &crate::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            self.seen.lock().unwrap().push(SeenStart {
                identity: config.identity.clone(),
                session_start: format!("{:?}", config.session_start),
            });
            orch.process_state
                .register_process(
                    config.run_id.clone(),
                    crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
                )
                .map_err(|error| error.to_string())?;
            orch.process_state.begin_turn(&config.run_id, "t");
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    fn record_identities(
        orch: &Orchestrator,
        name: &'static str,
    ) -> (
        SeenIdentities,
        crate::orchestrator::session::OrchestratorTestSessionBackend,
    ) {
        let seen = SeenIdentities::default();
        let recorder = seen.clone();
        let guard = crate::orchestrator::session::install_orchestrator_test_session_backend(
            orch,
            move || {
                Box::new(IdentityBackend {
                    name,
                    seen: recorder.clone(),
                })
            },
        );
        (seen, guard)
    }

    fn claude_account(
        orch: &Orchestrator,
        label: &str,
        auth: crate::credentials::ProviderAuth,
    ) -> String {
        orch.add_account(
            crate::credentials::ApiProvider::Anthropic,
            label.into(),
            auth,
            None,
        )
        .unwrap()
        .id
    }

    fn claude_profile() -> crate::credentials::ProviderAuth {
        crate::credentials::ProviderAuth::ClaudeProfile { oauth: None }
    }

    async fn pins(orch: &Orchestrator) -> (Option<String>, Option<String>) {
        orch.db
            .local
            .query_opt(
                "SELECT s.account_id, l.provider_account_id
                   FROM sessions s JOIN prepared_ordinary_launches l ON l.session_id=s.id
                  WHERE s.id='s' AND l.run_id='cold'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn fresh_auth(
        orch: &Orchestrator,
        provider: crate::credentials::RoutedProvider,
        model: Option<&'static str>,
    ) -> String {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            let identity = crate::orchestrator::session::resolve_routed_session_identity(
                &orch,
                provider,
                "s",
                Some("p"),
                model,
                None,
            )
            .ok()
            .flatten()
            .expect("a fresh launch routes");
            auth_of(&Some(identity))
        })
        .await
        .unwrap()
    }

    fn auth_of(identity: &Option<cairn_core_base::identity::UserIdentity>) -> String {
        let identity = identity.as_ref().expect("the backend received an identity");
        format!("{:?} {:?}", identity.claude_auth, identity.codex_auth)
    }

    async fn admit_pinned_claude(
        orch: &Orchestrator,
        request: cairn_core_base::storage::AdmissionRequest,
        snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
        pinned: &str,
        reason: crate::models::TurnStartReason,
    ) -> (Result<bool, String>, SeenIdentities) {
        admit_claude(orch, request, snapshot, pinned, Some(pinned), reason).await
    }

    async fn admit_claude(
        orch: &Orchestrator,
        request: cairn_core_base::storage::AdmissionRequest,
        mut snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
        pinned: &str,
        prepared_on: Option<&str>,
        reason: crate::models::TurnStartReason,
    ) -> (Result<bool, String>, SeenIdentities) {
        orch.db
            .local
            .execute(
                "UPDATE sessions SET account_id=?1 WHERE id='s'",
                (pinned.to_string(),),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET current_turn_id='t' WHERE id='j'", ())
            .await
            .unwrap();
        snapshot.reason = reason;
        snapshot.provider_account_id = prepared_on.map(str::to_string);
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        let prepared =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req")
                .await
                .unwrap()
                .unwrap();
        let (seen, _backend) = record_identities(orch, "Claude");
        let admitting = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            super::start_leased_for_test(&admitting, request, prepared, None)
        })
        .await
        .unwrap();
        (started, seen)
    }

    async fn no_supply_hold(orch: &Orchestrator) -> bool {
        crate::orchestrator::wakes::active_supply_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .is_none()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queued_launch_whose_account_cannot_serve_starts_on_another_subscription() {
        for (name, reason, unplaced, removed) in [
            (
                "reroute-removed-follow-up.db",
                crate::models::TurnStartReason::FollowUp,
                false,
                true,
            ),
            (
                "reroute-removed-unplaced-cold-start.db",
                crate::models::TurnStartReason::Initial,
                true,
                true,
            ),
            (
                "reroute-exhausted.db",
                crate::models::TurnStartReason::FollowUp,
                false,
                false,
            ),
        ] {
            let (orch, request, snapshot) = lifecycle_fixture(name).await;
            if unplaced {
                orch.db
                    .local
                    .execute("UPDATE jobs SET recipe_node_id=NULL WHERE id='j'", ())
                    .await
                    .unwrap();
            }
            let gone = claude_account(&orch, "Gone", claude_profile());
            let other = claude_account(&orch, "Other", claude_profile());
            if removed {
                orch.remove_account(&gone).unwrap();
            } else {
                orch.record_account_health(
                    &gone,
                    Vec::new(),
                    Some(crate::credentials::AccountBlock::Declared(4_102_444_800)),
                )
                .unwrap();
            }

            let (started, seen) =
                admit_pinned_claude(&orch, request, snapshot, &gone, reason).await;

            assert_eq!(started, Ok(true), "{name}");
            assert_eq!(
                pins(&orch).await,
                (Some(other.clone()), Some(other.clone())),
                "{name}: the session and the queued row name the account it runs on"
            );
            assert!(no_supply_hold(&orch).await, "{name}");
            let seen = seen.lock().unwrap().clone();
            assert_eq!(seen.len(), 1, "{name}");
            assert_eq!(
                auth_of(&seen[0].identity),
                fresh_auth(&orch, crate::credentials::RoutedProvider::Claude, None).await,
                "{name}: admission runs it where a fresh launch would"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rerouted_native_resume_starts_as_an_unpinned_launch_of_it_would() {
        let mut starts = Vec::new();
        for (name, prepared_on_gone) in [
            ("reroute-native-resume-admitted.db", true),
            ("reroute-native-resume-fresh.db", false),
        ] {
            let (orch, request, mut snapshot) = lifecycle_fixture(name).await;
            snapshot.session_start = cairn_core_base::storage::PreparedSessionStart::Resume {
                session_id: "s".into(),
                backend_id: "native-conversation".into(),
            };
            let gone = claude_account(&orch, "Gone", claude_profile());
            let other = claude_account(&orch, "Other", claude_profile());
            orch.remove_account(&gone).unwrap();

            let (started, seen) = admit_claude(
                &orch,
                request,
                snapshot,
                &gone,
                prepared_on_gone.then_some(gone.as_str()),
                crate::models::TurnStartReason::FollowUp,
            )
            .await;

            assert_eq!(started, Ok(true), "{name}");
            assert_eq!(pins(&orch).await.0, Some(other.clone()), "{name}");
            let replacement = {
                let orch = orch.clone();
                let other = other.clone();
                tokio::task::spawn_blocking(move || {
                    orch.resolve_available_routed_account(
                        crate::credentials::RoutedProvider::Claude,
                        Some("p"),
                        &other,
                        None,
                    )
                })
                .await
                .unwrap()
            };
            let seen = seen.lock().unwrap().clone();
            assert_eq!(seen.len(), 1, "{name}");
            assert_eq!(
                auth_of(&seen[0].identity),
                auth_of(&replacement),
                "{name}: it runs on the replacement account"
            );
            starts.push(seen[0].session_start.clone());
        }
        assert_eq!(
            starts[0],
            format!(
                "{:?}",
                crate::backends::SessionStart::Resume {
                    session_id: "s".into(),
                    backend_id: "native-conversation".into(),
                }
            )
        );
        assert_eq!(
            starts[0], starts[1],
            "the re-routed launch resumes the same native conversation an unpinned launch does"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queued_launch_whose_last_subscription_left_starts_on_the_api_key() {
        let (orch, request, snapshot) = lifecycle_fixture("reroute-claude-api-key.db").await;
        let gone = claude_account(&orch, "Gone", claude_profile());
        claude_account(
            &orch,
            "Key",
            crate::credentials::ProviderAuth::ApiKey {
                value: "sk-ant-reroute".into(),
            },
        );
        orch.remove_account(&gone).unwrap();

        let (started, seen) = admit_pinned_claude(
            &orch,
            request,
            snapshot,
            &gone,
            crate::models::TurnStartReason::FollowUp,
        )
        .await;

        assert_eq!(started, Ok(true));
        assert!(no_supply_hold(&orch).await);
        let seen = seen.lock().unwrap().clone();
        assert!(matches!(
            seen[0].identity.as_ref().and_then(|identity| identity.claude_auth.as_ref()),
            Some(crate::credentials::ClaudeAuth::ApiKey(key)) if key == "sk-ant-reroute"
        ));
        assert_eq!(
            pins(&orch).await,
            (Some(gone.clone()), Some(gone)),
            "the API-key fallback pins nothing"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queued_launch_whose_explicit_account_cannot_serve_still_holds() {
        let (orch, request, snapshot) = lifecycle_fixture("reroute-explicit.db").await;
        let chosen = claude_account(&orch, "Chosen", claude_profile());
        claude_account(&orch, "Other", claude_profile());
        orch.record_account_health(
            &chosen,
            Vec::new(),
            Some(crate::credentials::AccountBlock::Declared(4_102_444_800)),
        )
        .unwrap();
        let policy = serde_json::json!({
            "agents": {"builder": {"providerAccount": {"account": chosen}}}
        })
        .to_string();
        orch.db
            .local
            .execute("UPDATE executions SET snapshot=?1 WHERE id='e'", (policy,))
            .await
            .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET agent_config_id='builder' WHERE id='j'", ())
            .await
            .unwrap();

        let (started, seen) = admit_pinned_claude(
            &orch,
            request,
            snapshot,
            &chosen,
            crate::models::TurnStartReason::FollowUp,
        )
        .await;

        assert_eq!(
            started,
            Err(format!(
                "prepared ordinary launch account {chosen} is no longer available for claude"
            ))
        );
        assert!(
            !no_supply_hold(&orch).await,
            "the explicit account's supply holds it"
        );
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(pins(&orch).await, (Some(chosen.clone()), Some(chosen)));
    }

    async fn codex_account_gone_after_enqueue(
        name: &str,
        socket_live: bool,
        replacement: crate::credentials::ProviderAuth,
    ) -> (Orchestrator, String, String, String) {
        let token = codex_subscription(Some("chatgpt-pool"));
        let orch = codex_route_fixture(name, &token).await;
        if socket_live {
            orch.run_bearers.mark_callback_socket_live();
        }
        enqueue_codex(&orch).await;
        let gone = text(&orch, "SELECT account_id FROM sessions WHERE id='s'").await;
        let other = orch
            .add_account(
                crate::credentials::ApiProvider::OpenAI,
                "Replacement".into(),
                replacement,
                None,
            )
            .unwrap()
            .id;
        orch.remove_account(&gone).unwrap();
        (orch, token, gone, other)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pooled_codex_launch_whose_account_left_is_readmitted_on_the_new_shard() {
        let other_token = codex_subscription(Some("chatgpt-other"));
        let (orch, token, _gone, other) = codex_account_gone_after_enqueue(
            "reroute-codex-pooled.db",
            true,
            crate::credentials::ProviderAuth::OAuthToken {
                value: other_token.clone(),
            },
        )
        .await;
        let old_key = codex_pool_key(&orch, &token);
        let admitted = recorded_route(&orch).await;
        assert_eq!(admitted.key, Some(old_key.clone()));
        let (seen, _backend) = record_identities(&orch, "Codex");

        let (lease, snapshot, slot) = lease_cold_with_slot(&orch).await;
        let old_server = slot
            .as_ref()
            .expect("admitted onto the old account's pool")
            .server_id()
            .to_string();
        assert!(
            !start_cold(&orch, lease, snapshot, slot).await,
            "re-admitted, not started"
        );

        let new_key = codex_pool_key(&orch, &other_token);
        assert_eq!(
            recorded_route(&orch).await,
            RecordedRoute {
                route: Some("pooled".into()),
                reason: None,
                codex: true,
                key: Some(new_key.clone()),
                claim_key: Some(new_key.clone()),
                state: "queued".into(),
                enqueue_seq: admitted.enqueue_seq,
            }
        );
        assert_eq!(pins(&orch).await, (Some(other.clone()), Some(other)));
        assert!(no_supply_hold(&orch).await);
        assert_ne!(
            orch.codex_pool.reserve_slot(&old_key).server_id(),
            old_server,
            "the old account's pending shard lost its last ticket, so it is gone"
        );
        assert!(seen.lock().unwrap().is_empty());

        let (lease, snapshot, slot) = lease_cold_with_slot(&orch).await;
        let new_server = slot
            .as_ref()
            .expect("re-admitted onto the replacement account's pool")
            .concrete_key();
        assert!(new_server.starts_with(&new_key), "{new_server}");
        assert!(start_cold(&orch, lease, snapshot, slot).await, "started");

        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert!(matches!(
            seen[0].identity.as_ref().and_then(|identity| identity.codex_auth.as_ref()),
            Some(crate::credentials::CodexAuth::OAuthToken(token)) if *token == other_token
        ));
        assert_eq!(
            recorded_route(&orch).await.claim_key,
            Some(new_server),
            "its claim is the replacement shard's"
        );
        assert_eq!(orch.process_state.has_process("cold"), Some(true));
    }

    async fn lease_cold_with_slot(
        orch: &Orchestrator,
    ) -> (
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
        Option<crate::backends::codex::pool::SlotTicket>,
    ) {
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests
                    SET state='leased', lease_owner='ordinary-session-promoter',
                        lease_generation=lease_generation+1, lease_expires_at=9999999999
                  WHERE launch_key='ordinary:cold' AND state='queued'",
                (),
            )
            .await
            .unwrap();
        let request_id = text(
            orch,
            "SELECT request_id FROM runtime_admission_requests WHERE launch_key='ordinary:cold'",
        )
        .await;
        let mut lease =
            cairn_core_base::storage::get_admission_request(&orch.db.local, &request_id)
                .await
                .unwrap()
                .unwrap();
        let mut snapshot =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, &request_id)
                .await
                .unwrap()
                .unwrap();
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            let room =
                cairn_core_base::storage::SharedServerRoom::new(orch.codex_pool.joinable_keys());
            let slot =
                match super::pin_shared_slot(&orch, &mut lease, &mut snapshot, &room).unwrap() {
                    super::SharedSlot::Pinned(slot) => Some(slot),
                    super::SharedSlot::NotPooled => None,
                    super::SharedSlot::Replaced | super::SharedSlot::Requeued => {
                        panic!("the lease keeps its slot")
                    }
                };
            (lease, snapshot, slot)
        })
        .await
        .unwrap()
    }

    async fn start_cold(
        orch: &Orchestrator,
        lease: cairn_core_base::storage::AdmissionRequest,
        snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
        slot: Option<crate::backends::codex::pool::SlotTicket>,
    ) -> bool {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::start_leased_for_test(&orch, lease, snapshot, slot)
        })
        .await
        .unwrap()
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_codex_launch_whose_last_subscription_left_starts_on_the_api_key() {
        let (orch, _, gone, _) = codex_account_gone_after_enqueue(
            "reroute-codex-api-key.db",
            false,
            crate::credentials::ProviderAuth::ApiKey {
                value: "sk-openai-reroute".into(),
            },
        )
        .await;
        let (seen, _backend) = record_identities(&orch, "Codex");

        assert!(lease_and_start_cold(&orch).await, "started on the key");

        let seen = seen.lock().unwrap().clone();
        assert!(matches!(
            seen[0].identity.as_ref().and_then(|identity| identity.codex_auth.as_ref()),
            Some(crate::credentials::CodexAuth::ApiKey(key)) if key == "sk-openai-reroute"
        ));
        assert_eq!(pins(&orch).await, (Some(gone.clone()), Some(gone)));
        assert!(no_supply_hold(&orch).await);
    }
}
