#[doc(hidden)]
pub mod ask_resolution;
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
pub mod thread_delegation;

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

#[derive(Debug, Clone)]
pub struct AuthorityActor {
    pub principal: AuthorityPrincipal,
    pub audience: AuthorityAudience,
    pub context: AuthorityContext,
    // WHY: always the private database; grants are never replicated
    // (0166_authority_grants.sql), so a team-replica route would make a grant
    // enforceable but invisible and unrevocable.
    pub db: Arc<LocalDb>,
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub async fn resolve_actor(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<AuthorityActor> {
    if let Some(origin) = request.row_write_origin() {
        return Some(row_write_actor(orch, origin));
    }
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

pub async fn served_api_use(
    actor: &AuthorityActor,
    scope: &AuthorityScope,
) -> Result<AuthorityDecision, String> {
    client_grant(actor, scope, AuthorityReason::ServedApiRemoteUse).await
}

pub async fn client_grant(
    actor: &AuthorityActor,
    scope: &AuthorityScope,
    reason: AuthorityReason,
) -> Result<AuthorityDecision, String> {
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
        .unwrap_or(AuthorityDecision::Forbidden(reason));
    Ok(decision)
}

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

#[derive(Debug, Clone)]
pub struct InstrumentedWrite {
    pub mutation: AuthorityMutation,
    pub collection: String,
    pub summary: String,
}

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

// WHY: reads jobs.current_turn_id, not process_state: a durably suspended run's
// successor turn moves only the row, so the process would refuse a Turn grant.
pub async fn current_turn_for_run(
    orch: &Orchestrator,
    run_db: &LocalDb,
    run_id: &str,
) -> Option<String> {
    // WHY: a run with no owning job (a project-level chat) has no durable turn.
    durable_turn_for_run(run_db, run_id)
        .await
        .or_else(|| orch.process_state.get_current_turn_id(run_id))
}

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

pub async fn authorize(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
) -> Result<AuthorityDecision, String> {
    authorize_recorded(actor, request)
        .await
        .map(|(decision, _)| decision)
}

pub async fn authorize_recorded(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
) -> Result<(AuthorityDecision, Option<String>), String> {
    let decision = adjudicate(actor, request, true).await?;
    let event_id = journal(actor, request, &decision).await;
    Ok((decision, event_id))
}

pub async fn spend_held_approval(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
) -> Result<Option<AuthorityGrant>, String> {
    let decision = adjudicate(actor, request, true).await?;
    let AuthorityDecision::AllowedByGrant { grant_id, .. } = &decision else {
        return Ok(None);
    };
    let grant = get_grant(&actor.db, grant_id).await?;
    journal(actor, request, &decision).await;
    Ok(grant)
}

pub async fn spend_one_unused_approval(
    actor: &AuthorityActor,
    scope: &cairn_common::authorization::AuthorityScope,
) -> Result<bool, String> {
    let at = now();
    let candidates = store::candidate_grants_for_keys(
        &actor.db,
        &actor.audience.workspace_id,
        &scope.candidate_keys(),
    )
    .await
    .map_err(|e| format!("could not read authority grants: {e}"))?;
    for grant in candidates {
        let held = grant.scope == *scope
            && grant.audience == actor.audience
            && matches!(grant.lifetime, AuthorityLifetime::Once { .. })
            && grant.principal.run_id.is_some()
            && grant.principal.run_id == actor.context.run_id
            && !grant.is_spent(at);
        if held
            && store::consume_grant(&actor.db, &grant.id, at)
                .await
                .map_err(|e| format!("could not consume authority grant: {e}"))?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn adjudicate(
    actor: &AuthorityActor,
    request: &AuthorityRequest,
    consume: bool,
) -> Result<AuthorityDecision, String> {
    match policy::classify(&request.scope, request.owned_by_holder()) {
        AuthorityPolicy::Forbidden(reason) => Ok(AuthorityDecision::Forbidden(reason)),
        AuthorityPolicy::Direct => Ok(AuthorityDecision::Direct),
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
                if !grant.provenance.delegated_from.is_empty()
                    && !store::sources_live(&actor.db, &grant, at)
                        .await
                        .map_err(|e| format!("could not read authority grants: {e}"))?
                {
                    continue;
                }
                if consume && matches!(grant.lifetime, AuthorityLifetime::Once { .. }) {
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

#[derive(Debug, Clone)]
pub struct GrantIssue {
    pub request: AuthorityRequest,
    pub principal: AuthorityPrincipal,
    pub audience: AuthorityAudience,
    pub lifetime: AuthorityLifetimeKind,
    pub request_id: Option<String>,
    pub turn_id: Option<String>,
    pub session_id: Option<String>,
    pub expires_at: Option<i64>,
    pub provenance: AuthorityProvenance,
    pub constraints: AuthorityConstraintSet,
}

pub async fn issue_grant(db: &LocalDb, issue: GrantIssue) -> Result<AuthorityGrant, String> {
    let grant = build_grant(issue)?;
    persist_grant(db, &grant).await?;
    Ok(grant)
}

pub(crate) async fn issue_client_grant(
    db: &LocalDb,
    client_id: &str,
    issue: GrantIssue,
) -> Result<Option<AuthorityGrant>, String> {
    let grant = build_grant(issue)?;
    let issued = cairn_db::storage::served_api::insert_live_client_grant(db, client_id, &grant)
        .await
        .map_err(|e| format!("could not record authority grant: {e}"))?;
    Ok(issued.then_some(grant))
}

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

pub async fn live_standing_grants_for_external_principal(
    db: &LocalDb,
    principal: &cairn_common::identity::PrincipalRef,
) -> Result<Vec<AuthorityGrant>, String> {
    store::live_standing_grants_for_external_principal(db, WORKSPACE_ID, principal, now())
        .await
        .map_err(|e| format!("could not list standing authority grants: {e}"))
}

pub async fn grant_history(
    db: &LocalDb,
    at: i64,
    spent_limit: i64,
) -> Result<store::GrantHistory, String> {
    store::grant_history(db, WORKSPACE_ID, at, spent_limit)
        .await
        .map_err(|e| format!("could not list authority grant history: {e}"))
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
        assert!(authorize(&actor, &shown).await.unwrap().is_allowed());
    }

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

        assert!(gate(&actor, &request).await.unwrap().is_allowed());
        assert!(gate(&actor, &request).await.unwrap().is_allowed());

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
        assert!(issue_grant(&actor.db, spec).await.is_err());
    }
}
