//! The authorization service: one matcher, two boundary adapters.
//!
//! Everything an authorization decision needs passes through here —
//! normalization, policy classification, grant matching, atomic once
//! consumption, grant issue/revoke/list, and the decision journal. There is
//! deliberately no second path: a caller that wants to know whether something
//! is allowed asks [`gate`] or [`authorize`], and nothing else reads the grant
//! tables.
//!
//! # Two check points, one matcher
//!
//! [`gate`] runs after a mutation's target has been resolved and validated but
//! before any side effect, so that a suspend for approval leaves no partial
//! batch behind. [`authorize`] runs immediately before the mutation persists,
//! re-matching against live state and atomically consuming a once-grant. The
//! second call is not redundant: between the two a grant can expire, be
//! revoked, or be consumed by a concurrent authorization, and the thing that
//! must be authorized is the write that actually happens.
//!
//! # Relationship to the fence
//!
//! This service replaced the gate that used to stand in front of workspace
//! settings and workspace MCP writes. That gate borrowed the fence's host-path
//! machinery to express an authority concern — it prompted about
//! `~/.cairn/settings.yaml` as a path when the real question was whether every
//! future agent should gain a capability. The fence still owns genuine
//! containment (kernel sandbox denials, sensitive host reads, writes escaping
//! the project namespace); it no longer stands in for authority.

pub mod attachment_removal;
pub mod authority_prompt;
pub mod buckets;
pub mod containment_grants;
pub mod fence;
pub mod handoff;
pub mod holder;
pub mod normalize;
pub mod permission;
pub mod policy;
pub mod prepare;
pub mod prompts;
pub mod protected;
pub mod revoke;

use std::sync::Arc;

use cairn_common::authorization::{
    AuthorityAction, AuthorityAudience, AuthorityConstraintSet, AuthorityContext,
    AuthorityDecision, AuthorityGrant, AuthorityInstrument, AuthorityLifetime,
    AuthorityLifetimeKind, AuthorityMutation, AuthorityPlace, AuthorityPolicy, AuthorityPrincipal,
    AuthorityProvenance, AuthorityReason, AuthorityRequest, AuthorityScope,
};
use cairn_common::identity::AppearanceSnapshot;
use cairn_common::protocol::{RowWriteInstrument, RowWriteOrigin};
use cairn_db::storage::authority as store;
use cairn_db::storage::authority::NewAuthorizationEvent;

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

pub use normalize::WORKSPACE_ID;

/// Who is asking, in which database, bound to which live anchors.
///
/// Resolved once per verb call and threaded to every check in that call, so the
/// gate and the pre-persist re-check cannot disagree about who the actor is.
#[derive(Debug, Clone)]
pub struct AuthorityActor {
    /// Who is asking. Journaling and authority prompts resolve run identity
    /// through this principal; the grant matcher reads its own anchors from
    /// `context` instead.
    pub principal: AuthorityPrincipal,
    pub audience: AuthorityAudience,
    pub context: AuthorityContext,
    /// Always the private database. Grants are this install's own authorization
    /// state and are never replicated (see `0166_authority_grants.sql`), so the
    /// mint, the check, the listing, and revocation all address the same rows.
    /// Routing this to a team replica the way run-owned rows are routed is what
    /// would make a grant enforceable but invisible and unrevocable.
    pub db: Arc<LocalDb>,
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Resolve the acting principal, audience, and live lifetime anchors for a verb
/// request.
///
/// Returns `None` when the request carries no resolvable run identity. A caller
/// must treat that as "no authority to adjudicate this" and refuse, rather than
/// proceeding unauthenticated.
///
/// A request with a row-write origin resolves to the verified actor acting
/// through its instrument, never to a run: see [`row_write_actor`].
pub async fn resolve_actor(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<AuthorityActor> {
    if let Some(origin) = request.row_write_origin() {
        return Some(row_write_actor(orch, origin));
    }
    // The run's own rows may live in a team replica, so identity is resolved
    // through the router; the grants are not, so they are read from the private
    // database.
    let (ctx, run_db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let run_id = ctx.run_id.clone();
    let node_uri = cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
        .await
        .ok();
    let session_id = session_id_for_run(&run_db, &run_id).await;
    let turn_id = current_turn_for_run(orch, &run_db, &run_id).await;

    Some(AuthorityActor {
        principal: AuthorityPrincipal {
            node_uri,
            run_id: Some(run_id.clone()),
            agent_id: ctx.agent_config_id.clone(),
            ..Default::default()
        },
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        context: AuthorityContext {
            audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
            run_id: Some(run_id),
            turn_id,
            session_id,
            request_id: None,
            actor: None,
        },
        db: orch.db.local.clone(),
    })
}

/// The principal a store-authoring mutation (a Workspace project config commit)
/// is attributed to, taken only from the request's authenticated context: the
/// verified actor behind an operator's row write, or the calling agent's node
/// and run. A request carrying neither is refused rather than attributed to
/// this installation, and payload-supplied author text is never consulted.
pub async fn mutation_principal(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<cairn_common::identity::PrincipalRef, String> {
    use cairn_common::identity::{PrincipalPosition, PrincipalRef};
    let principal = if let Some(origin) = request.row_write_origin() {
        origin.actor.clone()
    } else {
        let run_id = request.run_id.as_deref().ok_or(
            "Refused: this change commits to the project's configuration store, which records \
             who made it, and the request carries no authenticated run or operator identity. \
             Nothing changed: send it from an agent's run, or make the change in the app.",
        )?;
        let node = cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
            .await
            .map_err(|error| {
                format!("Refused: the calling run's identity could not be resolved: {error}")
            })?;
        PrincipalRef::Agent {
            node,
            run_id: Some(run_id.to_string()),
        }
    };
    principal
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|error| format!("Refused: the acting principal is not valid: {error}"))?;
    Ok(principal)
}

/// The actor behind an operator's row write: the verified principal, acting
/// through its instrument (a page version, or the database browser), with no
/// run and no lifetime anchors.
///
/// It has no anchors on purpose. An instrument carries no turn or session to
/// bind a grant to, and [`adjudicate`] refuses every approval boundary to an
/// instrument outright, so no grant of any lifetime ever answers for one.
pub fn row_write_actor(orch: &Orchestrator, origin: &RowWriteOrigin) -> AuthorityActor {
    let instrument = match &origin.instrument {
        RowWriteInstrument::Page { page, version } => AuthorityInstrument::Page {
            page: page.clone(),
            version: *version,
            owner: origin.owner.clone(),
        },
        RowWriteInstrument::DbBrowser => AuthorityInstrument::DbBrowser {
            owner: origin.owner.clone(),
        },
    };
    AuthorityActor {
        principal: AuthorityPrincipal {
            node_uri: None,
            run_id: None,
            agent_id: None,
            actor: Some(origin.actor.clone()),
            instrument: Some(instrument),
        },
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        context: AuthorityContext {
            audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
            run_id: None,
            turn_id: None,
            session_id: None,
            request_id: None,
            actor: None,
        },
        db: orch.db.local.clone(),
    }
}

/// The actor behind a served-API request: the authenticated client's External
/// principal, with no run and no anchors. Only a standing grant bound to that
/// principal answers for it.
pub fn served_api_actor(
    db: Arc<LocalDb>,
    client: cairn_common::identity::PrincipalRef,
) -> AuthorityActor {
    AuthorityActor {
        principal: AuthorityPrincipal {
            actor: Some(client.clone()),
            ..Default::default()
        },
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        context: AuthorityContext {
            audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
            actor: Some(client),
            ..Default::default()
        },
        db,
    }
}

/// Whether a served-API client may spend `scope` (a remote provider's account):
/// allowed by a live standing grant bound to the client, else refused pending
/// the operator's grant. Policy is not consulted: using an account's credential
/// is direct for Cairn's own runs, and the served API asks a narrower question,
/// whether the operator granted this client remote use at all.
///
/// Not journaled here; the caller decides which outcomes reach the journal
/// ([`journal_served_api_decision`]).
pub async fn served_api_use(
    actor: &AuthorityActor,
    scope: &AuthorityScope,
) -> Result<AuthorityDecision, String> {
    client_grant(actor, scope, AuthorityReason::ServedApiRemoteUse).await
}

/// Whether a live standing grant bound to `actor`'s principal covers `scope`,
/// answered under `reason`. The one question every served-API client check
/// asks: a client holds exactly what the operator granted it, and policy is
/// not consulted, since no client act is ordinary work.
pub async fn client_grant(
    actor: &AuthorityActor,
    scope: &AuthorityScope,
    reason: AuthorityReason,
) -> Result<AuthorityDecision, String> {
    // A slot is used only through `slot_use`; no client holds one.
    if matches!(scope.place, AuthorityPlace::SecretSlot { .. }) {
        return Ok(AuthorityDecision::Forbidden(AuthorityReason::SecretSlotUse));
    }
    let request = AuthorityRequest::read(scope.clone(), String::new());
    let at = now();
    let candidates =
        store::candidate_grants(&actor.db, &actor.audience.workspace_id, &scope.shorthand())
            .await
            .map_err(|e| format!("could not read authority grants: {e}"))?;
    Ok(candidates
        .into_iter()
        .find(|grant| {
            matches!(grant.lifetime, AuthorityLifetime::Standing)
                && grant.principal.actor.is_some()
                && grant.matches(&request, &actor.context, at)
        })
        .map(|grant| AuthorityDecision::AllowedByGrant {
            grant_id: grant.id,
            reason,
        })
        .unwrap_or(AuthorityDecision::ApprovalRequired(reason)))
}

/// Whether a consumer may use a secret slot: allowed only by a live standing
/// grant bound to no actor whose `SlotBinding` names exactly the consumer,
/// audience and generation in `request`'s facts (the structural floor in
/// `AuthorityConstraintSet::covers` refuses any grant without one).
///
/// The sole reader of slot grants. Policy classifies every slot place
/// `Forbidden`, which is what every generic path (evaluation, approval cards,
/// served-API client grants) answers; this function does not consult that
/// classification, and it never returns `Direct` or `ApprovalRequired`.
///
/// Both outcomes are journaled under `principal`, whoever caused the use (a
/// run, a verified invoker, or this installation's orchestrator), recorded as
/// provenance only: it is never part of the binding.
///
/// A storage backend's use carries `record`, its purpose and operation. For
/// such a use a journal append that fails is this call's error, so the use is
/// refused rather than made unrecorded; any other use's failed append is
/// logged.
pub async fn slot_use(
    db: &Arc<LocalDb>,
    request: &AuthorityRequest,
    principal: AuthorityPrincipal,
    record: Option<cairn_common::authorization::SlotUseRecord>,
) -> Result<AuthorityDecision, String> {
    let decision = slot_grant(db, request).await?;
    let strict = record.is_some();
    match journal_slot(db, request, &principal, &decision, record, now()).await {
        Ok(_) => {}
        Err(error) if strict => {
            return Err(format!("the slot use could not be journaled: {error}"));
        }
        Err(error) => log::warn!("failed to journal authorization decision: {error}"),
    }
    Ok(decision)
}

/// Journal one decision about a secret slot under `principal`, with what a
/// storage backend's use records beside it, decided at `decided_at`: an
/// opening or act row, a closed window, or a refusal. The decision actor and
/// appearance are the cited grant's, as on every slot row.
pub(crate) async fn journal_slot(
    db: &LocalDb,
    request: &AuthorityRequest,
    principal: &AuthorityPrincipal,
    decision: &AuthorityDecision,
    record: Option<cairn_common::authorization::SlotUseRecord>,
    decided_at: i64,
) -> Result<String, String> {
    let reason = decision
        .reason()
        .ok_or("a direct decision is not journaled")?;
    let grant_id = match decision {
        AuthorityDecision::AllowedByGrant { grant_id, .. } => Some(grant_id.clone()),
        _ => None,
    };
    let (decision_actor, appearance_snapshot) = match grant_id.as_deref() {
        Some(grant_id) => match store::get_grant(db, grant_id).await {
            Ok(Some(grant)) => (
                grant.provenance.decision_actor,
                grant.provenance.appearance_snapshot,
            ),
            Ok(None) => {
                log::warn!("authority decision cites missing grant {grant_id}");
                (None, None)
            }
            Err(error) => {
                log::warn!("failed to load authority decision evidence: {error}");
                (None, None)
            }
        },
        None => (None, None),
    };
    let event = NewAuthorizationEvent {
        scope: request.scope.clone(),
        mutation: request.mutation_str().map(str::to_string),
        summary: request.summary.clone(),
        outcome: decision.as_str().to_string(),
        reason: reason.as_str().to_string(),
        principal: principal.clone(),
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        run_id: principal.run_id.clone(),
        request_uri: principal.node_uri.clone(),
        grant_id,
        decision_actor,
        appearance_snapshot,
        request_acceptance: None,
        slot_use: record,
        decided_at,
    };
    store::append_event(db, event)
        .await
        .map_err(|error| error.to_string())
}

fn slot_context() -> AuthorityContext {
    AuthorityContext {
        audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
        ..Default::default()
    }
}

/// [`slot_use`]'s decision, unjournaled: what is asked by a readiness probe or
/// a card's presence fact, which use nothing. The one reader of slot grants.
/// It must never precede an unseal: an unseal is admitted only through
/// [`slot_use`], which journals the decision.
pub(crate) async fn slot_grant(
    db: &LocalDb,
    request: &AuthorityRequest,
) -> Result<AuthorityDecision, String> {
    let reason = AuthorityReason::SecretSlotUse;
    if !request.requires_slot_binding() {
        return Err("slot_use answers only for a secret slot".into());
    }
    let context = slot_context();
    let at = now();
    let candidates = store::candidate_grants(db, WORKSPACE_ID, &request.scope.shorthand())
        .await
        .map_err(|e| format!("could not read authority grants: {e}"))?;
    let decision = candidates
        .into_iter()
        .find(|grant| {
            matches!(grant.lifetime, AuthorityLifetime::Standing)
                && grant.principal.actor.is_none()
                && grant.matches(request, &context, at)
        })
        .map(|grant| AuthorityDecision::AllowedByGrant {
            grant_id: grant.id,
            reason,
        })
        // A refusal, never a prompt: nothing about a slot use is answered by
        // approving the use. Only a new supply on a card binds a consumer.
        .unwrap_or(AuthorityDecision::Forbidden(reason));
    Ok(decision)
}

/// Journal one served-API remote-use decision, with the client's appearance.
pub async fn journal_served_api_decision(
    actor: &AuthorityActor,
    scope: &AuthorityScope,
    summary: &str,
    decision: &AuthorityDecision,
    appearance: &AppearanceSnapshot,
) {
    let Some(reason) = decision.reason() else {
        return;
    };
    let event = NewAuthorizationEvent {
        scope: scope.clone(),
        mutation: None,
        summary: summary.to_string(),
        outcome: decision.as_str().to_string(),
        reason: reason.as_str().to_string(),
        principal: actor.principal.clone(),
        audience: actor.audience.clone(),
        run_id: None,
        request_uri: None,
        grant_id: match decision {
            AuthorityDecision::AllowedByGrant { grant_id, .. } => Some(grant_id.clone()),
            _ => None,
        },
        decision_actor: actor.principal.actor.clone(),
        appearance_snapshot: Some(appearance.clone()),
        request_acceptance: None,
        slot_use: None,
        decided_at: now(),
    };
    if let Err(error) = store::append_event(&actor.db, event).await {
        log::warn!("failed to journal a served-API decision ({summary}): {error}");
    }
}

/// Journal one dev-instance launch connection against what admitted it: the
/// issuer of a launch ticket, or `None` for the operator's own credential. A
/// ticket issued to a run-less terminal is attributed to the run that created the
/// terminal, if one did, and the row names the terminal. A launch starts a process
/// under the user's account with no run transcript to record it, so this is where
/// it is attributed. A failure is logged and never fails the launch.
pub async fn journal_dev_instance_launch(
    orch: &Orchestrator,
    ticket_issuer: Option<&crate::dev_instances::launch_ticket::Issuer>,
) {
    use crate::dev_instances::launch_ticket::Issuer;
    let (run_id, terminal_uri, admitted_by) = match ticket_issuer {
        None => (None, None, "the operator credential".to_string()),
        Some(Issuer::Run(run_id)) => (
            Some(run_id.as_str()),
            None,
            format!("a one-time launch ticket issued to run {run_id}"),
        ),
        Some(Issuer::Terminal(terminal)) => (
            terminal.created_by_run_id.as_deref(),
            Some(terminal.uri.clone()),
            match &terminal.created_by_run_id {
                Some(creator) => format!(
                    "a one-time launch ticket issued to terminal {}, created by run {creator}",
                    terminal.uri
                ),
                None => format!(
                    "a one-time launch ticket issued to terminal {}, with no run recorded as its \
                     creator: the app or /api/invoke started it, or it is older than that record",
                    terminal.uri
                ),
            },
        ),
    };
    let request = McpCallbackRequest {
        run_id: run_id.map(str::to_string),
        ..Default::default()
    };
    let actor = match run_id {
        Some(_) => resolve_actor(orch, &request).await,
        None => None,
    };
    let (principal, audience, db) = match actor {
        Some(actor) => (actor.principal, actor.audience, actor.db),
        None => (
            AuthorityPrincipal::default(),
            AuthorityAudience::workspace(WORKSPACE_ID),
            orch.db.local.clone(),
        ),
    };
    let event = NewAuthorizationEvent {
        scope: AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: "cairn://dev/launch-ticket".to_string(),
            },
            AuthorityAction::Write,
        ),
        mutation: Some(AuthorityMutation::Create.as_str().to_string()),
        summary: format!("dev-instance launch admitted by {admitted_by}"),
        outcome: AuthorityDecision::Direct.as_str().to_string(),
        reason: AuthorityReason::WithinExistingAuthority
            .as_str()
            .to_string(),
        principal,
        audience,
        run_id: run_id.map(str::to_string),
        request_uri: terminal_uri,
        grant_id: None,
        decision_actor: None,
        appearance_snapshot: None,
        request_acceptance: None,
        slot_use: None,
        decided_at: now(),
    };
    if let Err(error) = store::append_event(&db, event).await {
        log::warn!("failed to journal a dev-instance launch: {error}");
    }
}

/// Journal an act the operator performed directly, through a credential-proven
/// door rather than a run's grant.
///
/// Such an act has no run transcript recording it, so this row is what
/// attributes it: the operator as principal and decision actor, the scope, and
/// the summary. Answers with the row id so the act's own record can cite it.
/// Failure propagates so an irreversible act cannot proceed without its record.
pub async fn journal_operator_act(
    db: &LocalDb,
    request: &AuthorityRequest,
    appearance: AppearanceSnapshot,
) -> cairn_db::storage::DbResult<String> {
    let operator = appearance.principal().clone();
    let reason = policy::classify(&request.scope, false)
        .reason()
        .unwrap_or(AuthorityReason::WithinExistingAuthority);
    let event = NewAuthorizationEvent {
        scope: request.scope.clone(),
        mutation: request.mutation_str().map(str::to_string),
        summary: request.summary.clone(),
        outcome: AuthorityDecision::Direct.as_str().to_string(),
        reason: reason.as_str().to_string(),
        principal: AuthorityPrincipal {
            actor: Some(operator.clone()),
            ..Default::default()
        },
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        run_id: None,
        request_uri: None,
        grant_id: None,
        decision_actor: Some(operator),
        appearance_snapshot: Some(appearance),
        request_acceptance: None,
        slot_use: None,
        decided_at: now(),
    };
    store::append_event(db, event).await
}

/// Journal a change to a project's library trust: the operator trusting the
/// project, confirming a definition's authority, or revoking trust, or the
/// runner clearing trust because the project's checkout moved.
///
/// `actor` is whoever caused the change. A clear the runner found on its own,
/// with no request to attribute it to, is journaled with no actor rather than
/// not at all. A failure is logged, never propagated.
pub async fn journal_project_library_act(
    db: &LocalDb,
    project_id: &str,
    mutation: AuthorityMutation,
    summary: String,
    actor: Option<cairn_common::identity::PrincipalRef>,
) -> Option<String> {
    let event = NewAuthorizationEvent {
        scope: AuthorityScope::new(
            AuthorityPlace::Project {
                project_id: project_id.to_string(),
            },
            AuthorityAction::Write,
        ),
        mutation: Some(mutation.as_str().to_string()),
        summary: summary.clone(),
        outcome: AuthorityDecision::Direct.as_str().to_string(),
        reason: AuthorityReason::ProjectLibraryTrust.as_str().to_string(),
        // The actor is the event's principal. The journal's decision-actor
        // columns take an actor only with the appearance that proved it, which
        // the trust acts do not carry.
        principal: AuthorityPrincipal {
            actor,
            ..Default::default()
        },
        audience: AuthorityAudience {
            project_id: Some(project_id.to_string()),
            ..AuthorityAudience::workspace(WORKSPACE_ID)
        },
        run_id: None,
        request_uri: None,
        grant_id: None,
        decision_actor: None,
        appearance_snapshot: None,
        request_acceptance: None,
        slot_use: None,
        decided_at: now(),
    };
    match store::append_event(db, event).await {
        Ok(id) => Some(id),
        Err(error) => {
            log::warn!("failed to journal a project library trust change ({summary}): {error}");
            None
        }
    }
}

/// One row an instrument-carried act wrote: what happened, to which table, and
/// the row it names.
#[derive(Debug, Clone)]
pub struct InstrumentedWrite {
    pub mutation: AuthorityMutation,
    /// The canonical collection the row belongs to (`.../db/<table>`).
    pub collection: String,
    /// The row URI, or a description when the row has none.
    pub summary: String,
}

/// Journal what an actor wrote through an instrument.
///
/// A row write is direct work by policy, and direct work is otherwise never
/// journaled. An act carried by an instrument is the exception: its principal
/// is not a run, so no run's transcript records who made it, and the journal
/// is the one durable place that attributes it (actor, appearance, and the
/// instrument in the principal). One event per row, so each carries its own
/// mutation. Journaling failures are logged, never propagated, as for every
/// other journal entry.
pub async fn journal_instrumented_write(
    actor: &AuthorityActor,
    appearance: &AppearanceSnapshot,
    writes: &[InstrumentedWrite],
) {
    for write in writes {
        let event = NewAuthorizationEvent {
            scope: AuthorityScope::new(
                AuthorityPlace::Resource {
                    canonical_uri: write.collection.clone(),
                },
                AuthorityAction::Write,
            ),
            mutation: Some(write.mutation.as_str().to_string()),
            summary: write.summary.clone(),
            outcome: AuthorityDecision::Direct.as_str().to_string(),
            reason: AuthorityReason::WithinExistingAuthority
                .as_str()
                .to_string(),
            principal: actor.principal.clone(),
            audience: actor.audience.clone(),
            run_id: None,
            request_uri: None,
            grant_id: None,
            decision_actor: actor.principal.actor.clone(),
            appearance_snapshot: Some(appearance.clone()),
            request_acceptance: None,
            slot_use: None,
            decided_at: now(),
        };
        if let Err(error) = store::append_event(&actor.db, event).await {
            log::warn!(
                "failed to journal an instrumented write of {}: {error}",
                write.summary
            );
        }
    }
}

/// The turn a `Turn` grant is compared against.
///
/// This reads `jobs.current_turn_id` rather than the in-memory process state,
/// and the distinction is load-bearing. When an approval arrives after the
/// inline wait budget the run has durably suspended: the successor turn is
/// created as a database row and `jobs.current_turn_id` is moved to it, but
/// nothing updates `process_state` before the verb is re-dispatched. Reading the
/// process would compare against the turn the run suspended FROM, so a `Turn`
/// grant would never authorize the very write it was minted for — the operator
/// would click "this turn" and be re-prompted. The durable row is the value that
/// is correct on both the inline and the suspended path.
pub(crate) async fn current_turn_for_run(
    orch: &Orchestrator,
    run_db: &LocalDb,
    run_id: &str,
) -> Option<String> {
    // A run with no owning job (a project-level chat) has no durable turn; fall
    // back to the live process so those runs can still hold a turn grant.
    durable_turn_for_run(run_db, run_id)
        .await
        .or_else(|| orch.process_state.get_current_turn_id(run_id))
}

/// The turn recorded on the run's owning job.
async fn durable_turn_for_run(run_db: &LocalDb, run_id: &str) -> Option<String> {
    let run_id = run_id.to_string();
    run_db
        .read(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT j.current_turn_id FROM runs r \
                         JOIN jobs j ON j.id = r.job_id WHERE r.id = ?1 LIMIT 1",
                        cairn_db::turso::params![run_id],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                })
            })
        })
        .await
        .ok()
        .flatten()
}

async fn session_id_for_run(db: &LocalDb, run_id: &str) -> Option<String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT session_id FROM runs WHERE id = ?1 LIMIT 1",
                    cairn_db::turso::params![run_id],
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            })
        })
    })
    .await
    .ok()
    .flatten()
}

/// Classify a request and look for an active matching grant, without consuming
/// anything.
///
/// A prompt or a refusal IS the outcome of this attempt, so those are journaled
/// here. An allow is not: the allow only becomes a fact when [`authorize`]
/// admits the write that actually persists.
pub async fn gate(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
) -> Result<AuthorityDecision, String> {
    let decision = adjudicate(actor, request, false).await?;
    if !decision.is_allowed() {
        journal(actor, request, &decision).await;
    }
    Ok(decision)
}

/// The final check, immediately before the mutation persists. Atomically
/// consumes a once-grant and journals the outcome.
pub async fn authorize(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
) -> Result<AuthorityDecision, String> {
    authorize_recorded(actor, request)
        .await
        .map(|(decision, _)| decision)
}

/// [`authorize`], also answering with the id of the decision row it journaled
/// (none for direct work, which is never journaled), so a record of what the
/// authorized act then did can cite the decision that allowed it.
pub async fn authorize_recorded(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
) -> Result<(AuthorityDecision, Option<String>), String> {
    let decision = adjudicate(actor, request, true).await?;
    let event_id = journal(actor, request, &decision).await;
    Ok((decision, event_id))
}

async fn adjudicate(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
    consume: bool,
) -> Result<AuthorityDecision, String> {
    // Structural invariants first: a Forbidden classification is not something a
    // grant can override, so it must be settled before any grant is read.
    match policy::classify(&request.scope, request.owned_by_holder()) {
        AuthorityPolicy::Forbidden(reason) => Ok(AuthorityDecision::Forbidden(reason)),
        // Ordinary work: no grant lookup, no journal entry. Keeping this path
        // free of authorization bookkeeping is what stops the model from
        // taxing every project edit.
        AuthorityPolicy::Direct => Ok(AuthorityDecision::Direct),
        // An instrument holds no authority of its own, and the actor behind it
        // did not ask for this boundary: the page's code did. No grant answers
        // for it and no prompt is raised; the boundary is simply closed to it.
        AuthorityPolicy::RequiresApproval(reason) if actor.principal.instrument.is_some() => {
            Ok(AuthorityDecision::Forbidden(reason))
        }
        AuthorityPolicy::RequiresApproval(reason) => {
            let at = now();
            let candidates = store::candidate_grants_for_keys(
                &actor.db,
                &actor.audience.workspace_id,
                &request.scope.candidate_keys(),
            )
            .await
            .map_err(|e| format!("could not read authority grants: {e}"))?;

            for grant in candidates {
                if !grant.matches(request, &actor.context, at) {
                    continue;
                }
                // A delegated grant answers only while every grant it was
                // delegated from is live.
                if !grant.provenance.delegated_from.is_empty()
                    && !store::sources_live(&actor.db, &grant, at)
                        .await
                        .map_err(|e| format!("could not read authority grants: {e}"))?
                {
                    continue;
                }
                if consume && matches!(grant.lifetime, AuthorityLifetime::Once { .. }) {
                    // Whoever wins this UPDATE owns the single use. A loser
                    // keeps scanning: another grant may still cover the
                    // request, and if none does the operator is asked again.
                    let won = store::consume_grant(&actor.db, &grant.id, at)
                        .await
                        .map_err(|e| format!("could not consume authority grant: {e}"))?;
                    if !won {
                        continue;
                    }
                }
                return Ok(AuthorityDecision::AllowedByGrant {
                    grant_id: grant.id,
                    reason,
                });
            }
            Ok(AuthorityDecision::ApprovalRequired(reason))
        }
    }
}

/// Append a decision to the journal. Journaling must never be the reason a
/// legitimate mutation fails, so a write failure is logged rather than
/// propagated — but a missing row is a real gap, so it is logged at warn.
async fn journal(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
    decision: &AuthorityDecision,
) -> Option<String> {
    let reason = decision.reason()?;
    let grant_id = match decision {
        AuthorityDecision::AllowedByGrant { grant_id, .. } => Some(grant_id.clone()),
        _ => None,
    };
    let (decision_actor, appearance_snapshot) = if let Some(grant_id) = grant_id.as_deref() {
        match store::get_grant(&actor.db, grant_id).await {
            Ok(Some(grant)) => (
                grant.provenance.decision_actor,
                grant.provenance.appearance_snapshot,
            ),
            Ok(None) => {
                log::warn!("authority decision cites missing grant {grant_id}");
                (None, None)
            }
            Err(error) => {
                log::warn!("failed to load authority decision evidence: {error}");
                (None, None)
            }
        }
    } else {
        (None, None)
    };
    let event = NewAuthorizationEvent {
        scope: request.scope.clone(),
        mutation: request.mutation_str().map(str::to_string),
        summary: request.summary.clone(),
        outcome: decision.as_str().to_string(),
        reason: reason.as_str().to_string(),
        principal: actor.principal.clone(),
        audience: actor.audience.clone(),
        run_id: actor.principal.run_id.clone(),
        request_uri: actor.principal.node_uri.clone(),
        grant_id,
        decision_actor,
        appearance_snapshot,
        request_acceptance: None,
        slot_use: None,
        decided_at: now(),
    };
    match store::append_event(&actor.db, event).await {
        Ok(id) => Some(id),
        Err(error) => {
            log::warn!("failed to journal authorization decision: {error}");
            None
        }
    }
}

// ============================================================================
// Issue, revoke, list
// ============================================================================

/// Everything an operator's approval decides, resolved into a grant.
///
/// The caller supplies the lifetime the operator chose; the anchors come from
/// context here, never from the caller, so no surface can mint a grant anchored
/// to a turn or session it does not belong to.
#[derive(Debug, Clone)]
pub struct GrantIssue {
    pub request: AuthorityRequest,
    pub principal: AuthorityPrincipal,
    pub audience: AuthorityAudience,
    pub lifetime: AuthorityLifetimeKind,
    /// Anchor for a `Once` lifetime: the permission request being answered.
    pub request_id: Option<String>,
    /// Anchor for a `Turn` lifetime. This is the turn the agent will CONTINUE
    /// in, not the one it was suspended from: an approval that expired the
    /// instant the agent resumed would never authorize anything.
    pub turn_id: Option<String>,
    /// Anchor for a `Session` lifetime.
    pub session_id: Option<String>,
    pub expires_at: Option<i64>,
    pub provenance: AuthorityProvenance,
    /// Typed narrowings. A grant with none covers its whole scope.
    pub constraints: AuthorityConstraintSet,
}

/// Mint and persist a grant.
///
/// A lifetime whose anchor cannot be resolved is an error rather than a silent
/// downgrade: quietly turning an unanchorable `Session` approval into a
/// `Standing` one would hand the operator far more than they agreed to, and
/// quietly turning it into `Once` would strand the run at the same prompt.
pub async fn issue_grant(db: &LocalDb, issue: GrantIssue) -> Result<AuthorityGrant, String> {
    let grant = build_grant(issue)?;
    persist_grant(db, &grant).await?;
    Ok(grant)
}

/// An independent card's single use belongs to its resolver, not to a future
/// tool call. Record it already spent so even a crash before the move cannot
/// leave authority another call could pick up.
pub(crate) async fn spend_queue_move_approval(
    actor: &AuthorityActor,
    issue: GrantIssue,
) -> Result<(), String> {
    let request = issue.request.clone();
    let AuthorityPolicy::RequiresApproval(reason) = policy::classify(&request.scope, false) else {
        return Err("The stored move is not an approval-bound queue action.".into());
    };
    if !matches!(request.scope.place, AuthorityPlace::ExecutionQueue { .. })
        || issue.lifetime != AuthorityLifetimeKind::Once
        || actor.principal.instrument.is_some()
    {
        return Err("Expected an independent single-use queue approval.".into());
    }
    let mut grant = build_grant(issue)?;
    grant
        .check(&request, &actor.context, now())
        .map_err(|mismatch| format!("Queue approval does not match: {}.", mismatch.as_str()))?;
    grant.consumed_at = Some(now());
    persist_grant(&actor.db, &grant).await?;
    journal(
        actor,
        &request,
        &AuthorityDecision::AllowedByGrant {
            grant_id: grant.id,
            reason,
        },
    )
    .await;
    Ok(())
}

fn build_grant(issue: GrantIssue) -> Result<AuthorityGrant, String> {
    if issue.request.requires_slot_binding() {
        return Err(
            "a secret slot is bound only by the operator storing it on a secret_slot card".into(),
        );
    }
    let lifetime = match issue.lifetime {
        AuthorityLifetimeKind::Once => AuthorityLifetime::Once {
            request_id: issue.request_id.clone().ok_or_else(|| {
                "a once grant must be anchored to the request that approved it".to_string()
            })?,
        },
        AuthorityLifetimeKind::Turn => AuthorityLifetime::Turn {
            turn_id: issue.turn_id.clone().ok_or_else(|| {
                "a turn grant needs the turn the run continues in; none was resolvable".to_string()
            })?,
        },
        AuthorityLifetimeKind::Session => AuthorityLifetime::Session {
            session_id: issue.session_id.clone().ok_or_else(|| {
                "a session grant needs the run's durable session id; none was resolvable"
                    .to_string()
            })?,
        },
        AuthorityLifetimeKind::Standing => AuthorityLifetime::Standing,
    };

    Ok(AuthorityGrant {
        id: uuid::Uuid::new_v4().to_string(),
        scope: issue.request.scope.clone(),
        principal: issue.principal,
        audience: issue.audience,
        lifetime,
        constraints: issue.constraints,
        provenance: issue.provenance,
        created_at: now(),
        expires_at: issue.expires_at,
        consumed_at: None,
        revoked_at: None,
        lapsed_at: None,
    })
}

async fn persist_grant(db: &LocalDb, grant: &AuthorityGrant) -> Result<(), String> {
    store::insert_grant(db, grant)
        .await
        .map_err(|e| format!("could not record authority grant: {e}"))
}

/// Revoke a grant. Takes effect on the next authorization check — there is no
/// cached copy anywhere, because every check reads the grant rows fresh.
pub async fn revoke_grant(
    db: &LocalDb,
    grant_id: &str,
    revoked_by: Option<&str>,
) -> Result<bool, String> {
    store::revoke_grant(db, grant_id, revoked_by, now())
        .await
        .map_err(|e| format!("could not revoke authority grant: {e}"))
}

pub async fn get_grant(db: &LocalDb, grant_id: &str) -> Result<Option<AuthorityGrant>, String> {
    store::get_grant(db, grant_id)
        .await
        .map_err(|e| format!("could not read authority grant: {e}"))
}

pub async fn list_grants(db: &LocalDb, limit: i64) -> Result<Vec<AuthorityGrant>, String> {
    store::list_grants(db, WORKSPACE_ID, limit)
        .await
        .map_err(|e| format!("could not list authority grants: {e}"))
}

pub async fn events_citing(
    db: &LocalDb,
    grant_id: &str,
) -> Result<Vec<store::AuthorizationEventRecord>, String> {
    store::events_citing_grant(db, grant_id)
        .await
        .map_err(|e| format!("could not read authorization decisions: {e}"))
}

pub async fn recent_decisions(
    db: &LocalDb,
    limit: i64,
) -> Result<Vec<store::AuthorizationEventRecord>, String> {
    store::list_events(db, WORKSPACE_ID, limit)
        .await
        .map_err(|e| format!("could not read authorization decisions: {e}"))
}

/// The operator-facing sentence for a refusal, naming the scope so the message
/// says what would need approving rather than just that something failed.
pub fn refusal_message(request: &AuthorityRequest, reason: AuthorityReason) -> String {
    match reason {
        AuthorityReason::StructurallyInvalid => format!(
            "Refused: {} is not a structurally valid mutation, so no approval can permit it.",
            request.summary
        ),
        _ => format!(
            "Denied: {} requires operator approval ({}). Scope: {}",
            request.summary,
            reason.as_str(),
            request.scope.shorthand()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::authorization::{AuthorityConstraint, AuthorityMutation, AuthorityReason};

    /// An actor is a plain value, so the whole decision loop is exercisable
    /// against a real database without standing up an orchestrator. That is
    /// deliberate: the matcher is the part that must be right, and it should be
    /// testable without the machinery around it.
    async fn actor(name: &str) -> AuthorityActor {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        AuthorityActor {
            principal: AuthorityPrincipal {
                node_uri: Some("cairn://p/cairn/1/1/builder".to_string()),
                run_id: Some("run-1".to_string()),
                agent_id: Some("build".to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            context: AuthorityContext {
                audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
                run_id: Some("run-1".to_string()),
                turn_id: Some("turn-1".to_string()),
                session_id: Some("sess-1".to_string()),
                request_id: None,
                actor: None,
            },
            db: std::sync::Arc::new(db),
        }
    }

    /// A stand-in configuration identity. Real ones come from
    /// `fingerprint_mcp_config`; these tests only need two digests that differ
    /// when the configuration differs.
    fn fingerprint(digest: &str) -> cairn_common::authorization::McpConfigFingerprint {
        cairn_common::authorization::McpConfigFingerprint {
            algorithm: "sha256".to_string(),
            encoding_version: 1,
            digest: digest.to_string(),
        }
    }

    fn mcp_request(server: &str, mutation: AuthorityMutation) -> AuthorityRequest {
        mcp_request_with(server, mutation, "config-a")
    }

    fn mcp_request_with(
        server: &str,
        mutation: AuthorityMutation,
        digest: &str,
    ) -> AuthorityRequest {
        normalize::workspace_mcp_write(WORKSPACE_ID, server, mutation, fingerprint(digest)).unwrap()
    }

    fn issue(request: &AuthorityRequest, lifetime: AuthorityLifetimeKind) -> GrantIssue {
        GrantIssue {
            request: request.clone(),
            // An anchored grant is bound to the run it was minted for, so the
            // fixture has to mint as the run that will later ask.
            principal: AuthorityPrincipal {
                node_uri: Some("cairn://p/cairn/1/1/builder".to_string()),
                run_id: Some("run-1".to_string()),
                agent_id: Some("build".to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            lifetime,
            request_id: Some("perm-1".to_string()),
            turn_id: Some("turn-1".to_string()),
            session_id: Some("sess-1".to_string()),
            expires_at: None,
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".to_string(),
                ..Default::default()
            },
            // The same derivation `mint_authority_grant` uses. A fixture that
            // minted less than the real path does would test a grant the system
            // never issues.
            constraints: AuthorityConstraintSet::for_approval(
                request,
                request.bind_act().as_ref(),
                lifetime,
            )
            .expect("a fixture request names everything its approval binds"),
        }
    }

    fn settings_value(value: serde_json::Value) -> AuthorityRequest {
        normalize::workspace_settings_section_write(WORKSPACE_ID, "models", &value).unwrap()
    }

    /// A card shows one value; Once spends only on that value, and a different
    /// value by the same run is asked about afresh.
    #[tokio::test]
    async fn a_once_grant_for_one_settings_value_does_not_cover_another() {
        let actor = actor("authz-once-value.db").await;
        let shown = settings_value(serde_json::json!({"pools": {"fast": ["a"]}}));
        let other = settings_value(serde_json::json!({"pools": {"fast": ["b"]}}));
        issue_grant(&actor.db, issue(&shown, AuthorityLifetimeKind::Once))
            .await
            .unwrap();

        assert_eq!(
            gate(&actor, &other).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
        assert_eq!(
            authorize(&actor, &other).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
        // The different value did not spend it: the shown value still lands.
        assert!(authorize(&actor, &shown).await.unwrap().is_allowed());
    }

    /// The same for an MCP write: a Once approval of one configuration is not
    /// spent by another configuration under the same name and mutation.
    #[tokio::test]
    async fn a_once_grant_for_one_mcp_configuration_does_not_cover_another() {
        let actor = actor("authz-once-mcp.db").await;
        let shown = mcp_request_with("linear", AuthorityMutation::Update, "config-a");
        let other = mcp_request_with("linear", AuthorityMutation::Update, "config-b");
        issue_grant(&actor.db, issue(&shown, AuthorityLifetimeKind::Once))
            .await
            .unwrap();
        assert!(!authorize(&actor, &other).await.unwrap().is_allowed());
        assert!(authorize(&actor, &shown).await.unwrap().is_allowed());
    }

    /// A Once grant persisted before the act binding existed carries no
    /// `ExactAct`. It covers nothing, so the operator is asked again.
    #[tokio::test]
    async fn a_once_grant_that_binds_no_act_is_asked_about_again() {
        let actor = actor("authz-once-legacy.db").await;
        let request = settings_value(serde_json::json!(1));
        let mut legacy = issue(&request, AuthorityLifetimeKind::Once);
        legacy.constraints =
            AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: request.mutation.into_iter().collect(),
            }]);
        issue_grant(&actor.db, legacy).await.unwrap();
        assert_eq!(
            gate(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
    }

    /// A Once grant whose act binding the scrub migration blanked, stored the
    /// way that migration leaves it, still loads and authorizes nothing, not
    /// even the act it was minted for.
    #[tokio::test]
    async fn a_once_grant_with_a_scrubbed_act_binding_is_asked_about_again() {
        let actor = actor("authz-once-scrubbed.db").await;
        let request = settings_value(serde_json::json!({"api_key": "sk-dummy"}));
        let mut scrubbed = issue(&request, AuthorityLifetimeKind::Once);
        scrubbed.constraints = AuthorityConstraintSet::parse(&format!(
            r#"{{"version":{},"constraints":[
                {{"constraint":"mutation_modes","modes":["update"]}},
                {{"constraint":"exact_act","digest":{{"algorithm":"sha256","encoding_version":1,"digest":""}}}}
            ]}}"#,
            cairn_common::authorization::AUTHORITY_MODEL_VERSION
        ))
        .unwrap();
        issue_grant(&actor.db, scrubbed).await.unwrap();
        assert_eq!(
            gate(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
    }

    /// Standing means "this kind of act": it is minted without an act binding
    /// and covers every value written to its section.
    #[tokio::test]
    async fn a_standing_grant_covers_every_value_of_its_section() {
        let actor = actor("authz-standing-value.db").await;
        let shown = settings_value(serde_json::json!(1));
        issue_grant(&actor.db, issue(&shown, AuthorityLifetimeKind::Standing))
            .await
            .unwrap();
        for value in [serde_json::json!(1), serde_json::json!(2)] {
            assert!(authorize(&actor, &settings_value(value))
                .await
                .unwrap()
                .is_allowed());
        }
    }

    /// The turn a `Turn` grant is compared against must come from the durable
    /// row, not the live process.
    ///
    /// This is the regression for the suspended-approval path: `ensure_successor_turn`
    /// moves `jobs.current_turn_id` to the successor and never touches
    /// `process_state`, so an authorization that read the process would compare
    /// against the turn the run suspended FROM and refuse the very write the
    /// operator approved "for this turn".
    #[tokio::test]
    async fn the_turn_anchor_comes_from_the_durable_row() {
        let db = cairn_core_base::storage::migrated_test_db("authz-turn-anchor.db").await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, \
                     updated_at) VALUES ('p','default','P','p','/tmp',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, project_id, status, created_at, updated_at) \
                     VALUES ('j','p','running',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs(id, job_id, status, session_id, created_at, updated_at) \
                     VALUES ('run-1','j','live','sess-1',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, \
                     start_reason, created_at, updated_at) \
                     VALUES ('turn-successor','sess-1','run-1','j',2,'running',\
                     'permission_response',1,1)",
                    (),
                )
                .await?;
                // The successor turn is recorded on the job exactly as
                // `ensure_successor_turn` records it on the suspended path.
                conn.execute(
                    "UPDATE jobs SET current_turn_id = 'turn-successor' WHERE id = 'j'",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .expect("seed the run and its owning job");

        assert_eq!(
            durable_turn_for_run(&db, "run-1").await.as_deref(),
            Some("turn-successor")
        );
        assert_eq!(durable_turn_for_run(&db, "run-missing").await, None);
    }

    #[tokio::test]
    async fn ordinary_work_is_direct_and_leaves_no_authorization_trace() {
        let actor = actor("authz-direct.db").await;
        // A project-scoped place is not a boundary in v1.
        let project = AuthorityRequest::new(
            cairn_common::authorization::AuthorityScope::new(
                cairn_common::authorization::AuthorityPlace::Project {
                    project_id: "proj".to_string(),
                },
                cairn_common::authorization::AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            "edit the project".to_string(),
        );
        assert_eq!(
            gate(&actor, &project).await.unwrap(),
            AuthorityDecision::Direct
        );
        assert_eq!(
            authorize(&actor, &project).await.unwrap(),
            AuthorityDecision::Direct
        );
        // Direct work must not pay for authorization bookkeeping.
        assert!(recent_decisions(&actor.db, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_boundary_asks_then_a_standing_grant_authorizes_it_repeatedly() {
        let actor = actor("authz-standing.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);

        assert_eq!(
            gate(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
        // The prompt is journaled with its stable reason and cites no grant.
        let prompted = recent_decisions(&actor.db, 10).await.unwrap();
        assert_eq!(prompted.len(), 1);
        assert_eq!(prompted[0].outcome, "approval_required");
        assert_eq!(prompted[0].reason, "workspace_tool_capability");
        assert!(prompted[0].grant_id.is_none());

        let decision_actor = cairn_common::identity::PrincipalRef::Agent {
            node: "cairn://p/cairn/1/1/builder".to_string(),
            run_id: Some("run-1".to_string()),
        };
        let appearance_snapshot: cairn_common::identity::AppearanceSnapshot =
            serde_json::from_value(serde_json::json!({
                "principal": decision_actor,
                "transport": "resource_patch",
                "address": {
                    "kind": "resource",
                    "node": "cairn://p/cairn/1/1/builder"
                },
                "verification": {
                    "method": "node_session",
                    "status": "verified",
                    "issuer": null,
                    "subject": null,
                    "session": "run-1",
                    "credential_ref": null,
                    "strength": "authenticated-node-session",
                    "verified_at": 1
                },
                "at": 1,
                "sequence": null,
                "delegation": [],
                "terminal_represented": null
            }))
            .unwrap();
        let mut grant_issue = issue(&request, AuthorityLifetimeKind::Standing);
        grant_issue.provenance.decision_actor = Some(decision_actor.clone());
        grant_issue.provenance.appearance_snapshot = Some(appearance_snapshot.clone());
        let grant = issue_grant(&actor.db, grant_issue).await.unwrap();

        // Standing authority is reusable, and every allow cites the grant.
        for _ in 0..2 {
            let decision = authorize(&actor, &request).await.unwrap();
            assert_eq!(
                decision,
                AuthorityDecision::AllowedByGrant {
                    grant_id: grant.id.clone(),
                    reason: AuthorityReason::WorkspaceToolCapability,
                }
            );
        }
        let cited = events_citing(&actor.db, &grant.id).await.unwrap();
        assert_eq!(cited.len(), 2);
        assert!(cited
            .iter()
            .all(|event| event.outcome == "allowed_by_grant"));
        assert!(cited
            .iter()
            .all(|event| event.decision_actor.as_ref() == Some(&decision_actor)));
        assert!(cited
            .iter()
            .all(|event| event.appearance_snapshot.as_ref() == Some(&appearance_snapshot)));
    }

    /// An instrument holds no authority: even a standing grant for the exact
    /// scope does not answer for a page write, and no prompt is raised.
    #[tokio::test]
    async fn an_instrument_never_crosses_a_boundary_even_with_a_standing_grant() {
        let mut actor = actor("authz-instrument.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Standing))
            .await
            .unwrap();
        actor.principal = AuthorityPrincipal {
            actor: Some(cairn_common::identity::PrincipalRef::Machine {
                device_id: "device-1".to_string(),
            }),
            instrument: Some(AuthorityInstrument::Page {
                page: "cairn://p/cairn/t/pages/board".to_string(),
                version: 1,
                owner: "cairn://p/cairn/t".to_string(),
            }),
            ..Default::default()
        };
        for decision in [
            gate(&actor, &request).await.unwrap(),
            authorize(&actor, &request).await.unwrap(),
        ] {
            assert_eq!(
                decision,
                AuthorityDecision::Forbidden(AuthorityReason::WorkspaceToolCapability)
            );
        }
    }

    /// Stored principals predate `actor` and `instrument`, and keep decoding;
    /// a principal without them serializes exactly as before.
    #[test]
    fn principal_json_round_trips_with_and_without_the_typed_actor() {
        let legacy =
            r#"{"node_uri":"cairn://p/cairn/1/1/builder","run_id":"run-1","agent_id":"build"}"#;
        let decoded: AuthorityPrincipal = serde_json::from_str(legacy).unwrap();
        assert_eq!(decoded.actor, None);
        assert_eq!(decoded.instrument, None);
        assert_eq!(serde_json::to_string(&decoded).unwrap(), legacy);

        let page = AuthorityPrincipal {
            actor: Some(cairn_common::identity::PrincipalRef::Human {
                issuer: "https://auth.example".to_string(),
                subject: "user-1".to_string(),
                organization: None,
            }),
            instrument: Some(AuthorityInstrument::Page {
                page: "cairn://p/cairn/t/pages/board".to_string(),
                version: 3,
                owner: "cairn://p/cairn/t".to_string(),
            }),
            ..Default::default()
        };
        let json = serde_json::to_value(&page).unwrap();
        assert_eq!(json["actor"]["kind"], "human");
        assert_eq!(
            json["instrument"],
            serde_json::json!({"kind": "page", "page": "cairn://p/cairn/t/pages/board", "version": 3, "owner": "cairn://p/cairn/t"})
        );
        assert_eq!(
            serde_json::from_value::<AuthorityPrincipal>(json).unwrap(),
            page
        );
    }

    #[tokio::test]
    async fn revoking_a_standing_grant_restores_the_prompt() {
        let actor = actor("authz-revoke.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        let grant = issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Standing))
            .await
            .unwrap();
        assert!(gate(&actor, &request).await.unwrap().is_allowed());

        assert!(revoke_grant(&actor.db, &grant.id, Some("mitch"))
            .await
            .unwrap());
        assert_eq!(
            gate(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_once_grant_authorizes_exactly_one_mutation() {
        let actor = actor("authz-once.db").await;
        let request = mcp_request("linear", AuthorityMutation::Create);
        issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Once))
            .await
            .unwrap();

        // The gate peeks without spending it, so deciding whether to prompt does
        // not consume the operator's single use.
        assert!(gate(&actor, &request).await.unwrap().is_allowed());
        assert!(gate(&actor, &request).await.unwrap().is_allowed());

        // The pre-persist check is what spends it.
        assert!(authorize(&actor, &request).await.unwrap().is_allowed());
        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_turn_grant_stops_at_the_turn_boundary() {
        let mut actor = actor("authz-turn.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Turn))
            .await
            .unwrap();
        assert!(authorize(&actor, &request).await.unwrap().is_allowed());

        actor.context.turn_id = Some("turn-2".to_string());
        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_session_grant_survives_the_turn_but_not_the_session() {
        let mut actor = actor("authz-session.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Session))
            .await
            .unwrap();

        actor.context.turn_id = Some("turn-9".to_string());
        assert!(authorize(&actor, &request).await.unwrap().is_allowed());

        actor.context.session_id = Some("sess-2".to_string());
        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_grant_authorizes_only_the_mutation_the_operator_was_shown() {
        let actor = actor("authz-narrow.db").await;
        // Approving "reconfigure linear" must not also approve deleting it.
        let reconfigure = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(
            &actor.db,
            issue(&reconfigure, AuthorityLifetimeKind::Standing),
        )
        .await
        .unwrap();

        assert!(authorize(&actor, &reconfigure).await.unwrap().is_allowed());
        let remove = mcp_request("linear", AuthorityMutation::Delete);
        assert_eq!(
            authorize(&actor, &remove).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_grant_for_one_tool_never_authorizes_another() {
        let actor = actor("authz-other-tool.db").await;
        let linear = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(&actor.db, issue(&linear, AuthorityLifetimeKind::Standing))
            .await
            .unwrap();

        let github = mcp_request("github", AuthorityMutation::Update);
        assert_eq!(
            authorize(&actor, &github).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn capability_bearing_settings_ask_while_preferences_stay_direct() {
        let actor = actor("authz-settings.db").await;
        let models = normalize::workspace_settings_write(WORKSPACE_ID, "models").unwrap();
        assert_eq!(
            gate(&actor, &models).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );

        let keybinds = normalize::workspace_settings_write(WORKSPACE_ID, "keybinds").unwrap();
        assert_eq!(
            gate(&actor, &keybinds).await.unwrap(),
            AuthorityDecision::Direct
        );

        // An unclassified section fails closed rather than defaulting to direct.
        let unknown = normalize::workspace_settings_write(WORKSPACE_ID, "futureThing").unwrap();
        assert_eq!(
            gate(&actor, &unknown).await.unwrap(),
            AuthorityDecision::ApprovalRequired(
                AuthorityReason::UnclassifiedWorkspaceSettingsSection
            )
        );
    }

    #[tokio::test]
    async fn an_expired_standing_grant_stops_authorizing() {
        let actor = actor("authz-expiry.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        let mut spec = issue(&request, AuthorityLifetimeKind::Standing);
        // Already past by the time it is written.
        spec.expires_at = Some(1);
        issue_grant(&actor.db, spec).await.unwrap();

        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_lifetime_whose_anchor_is_missing_is_refused_not_downgraded() {
        let actor = actor("authz-anchor.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        let mut spec = issue(&request, AuthorityLifetimeKind::Session);
        spec.session_id = None;
        // Quietly widening this to standing would hand over far more than the
        // operator agreed to; quietly narrowing it would strand the run.
        assert!(issue_grant(&actor.db, spec).await.is_err());
    }
}
