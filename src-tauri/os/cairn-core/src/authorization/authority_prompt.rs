use std::collections::BTreeMap;

use cairn_common::authorization::{
    ActBinding, AuthorityAudience, AuthorityConstraintSet, AuthorityDecision,
    AuthorityLifetimeKind, AuthorityPrincipal, AuthorityReason, AuthorityRequest,
};
use serde::{Deserialize, Serialize};

use crate::authorization::{self, AuthorityActor};
use crate::callback::types::McpCallbackRequest;
use crate::models::Fence;
use crate::orchestrator::Orchestrator;

use super::permission::{await_permission_decision, PermissionWait};

pub const AUTHORITY_KIND: &str = "authority_request";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthorityPromptDetail {
    pub kind: String,
    pub verb: String,
    pub authority: AuthorityRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub act: Option<ActBinding>,
    pub reason: AuthorityReason,
    pub principal: AuthorityPrincipal,
    pub audience: AuthorityAudience,
    pub request: McpCallbackRequest,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub queue_move_ask: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_move_owner: Option<QueueMoveOwner>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub minted: BTreeMap<AuthorityLifetimeKind, AuthorityConstraintSet>,
}

pub const HOLDER_DRIFT_REFUSAL: &str = "the asker's holder changed since this card was raised \
     (its issue resolved or moved, or its thread closed), so nothing was minted; the request \
     will be asked again";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueMoveOwner {
    pub thread_id: Option<String>,
    pub thread_name: String,
}

impl AuthorityPromptDetail {
    pub fn new(
        verb: &str,
        authority: &AuthorityRequest,
        reason: AuthorityReason,
        principal: AuthorityPrincipal,
        audience: AuthorityAudience,
        request: McpCallbackRequest,
    ) -> Self {
        Self {
            kind: AUTHORITY_KIND.to_string(),
            verb: verb.to_string(),
            authority: authority.clone(),
            act: authority.bind_act(),
            reason,
            principal,
            audience,
            request,
            queue_move_ask: false,
            queue_move_owner: None,
            minted: BTreeMap::new(),
        }
        .with_minted_sets()
    }

    fn with_minted_sets(mut self) -> Self {
        if self.authority.bucket_place().is_some() {
            for lifetime in AuthorityLifetimeKind::ALL {
                if let Ok(set) = AuthorityConstraintSet::for_approval(
                    &self.authority,
                    self.act.as_ref(),
                    lifetime,
                ) {
                    self.minted.insert(lifetime, set);
                }
            }
        }
        self
    }

    pub fn refreshed(&self, fresh: cairn_common::standing_grant::HolderFacts) -> Self {
        let mut card = self.clone();
        card.authority.facts.holder = Some(fresh);
        card.minted.clear();
        card.with_minted_sets()
    }

    pub fn minted_for_answer(
        &self,
        fresh: Option<cairn_common::standing_grant::HolderFacts>,
        lifetime: AuthorityLifetimeKind,
    ) -> Result<Option<AuthorityConstraintSet>, String> {
        if self.minted.is_empty() {
            return Ok(None);
        }
        let stored = self
            .minted
            .get(&lifetime)
            .ok_or_else(|| format!("this card does not offer a {} approval", lifetime.as_str()))?;
        let mut now = self.authority.clone();
        now.facts.holder = fresh;
        match AuthorityConstraintSet::for_approval(&now, self.act.as_ref(), lifetime) {
            Ok(current) if current == *stored => Ok(Some(stored.clone())),
            _ => Err(HOLDER_DRIFT_REFUSAL.to_string()),
        }
    }

    pub fn scope_shorthand(&self) -> String {
        self.authority.scope.shorthand()
    }
}

pub fn parse_authority_detail(tool_input: &str) -> Option<AuthorityPromptDetail> {
    let detail: AuthorityPromptDetail = serde_json::from_str(tool_input).ok()?;
    (detail.kind == AUTHORITY_KIND).then_some(detail)
}

pub fn queue_move_ask(
    actor: &AuthorityActor,
    request: McpCallbackRequest,
    authority: &AuthorityRequest,
    reason: AuthorityReason,
) -> AuthorityPromptDetail {
    let mut detail = AuthorityPromptDetail::new(
        "write",
        authority,
        reason,
        actor.principal.clone(),
        actor.audience.clone(),
        request,
    );
    detail.queue_move_ask = true;
    detail
}

#[derive(Debug)]
pub enum AuthorityGate {
    Allow,
    Deny(String),
    Suspended,
    Unavailable(String),
}

pub async fn raise_authority(
    orch: &Orchestrator,
    actor: &AuthorityActor,
    fence: Fence,
    request: &McpCallbackRequest,
    verb: &'static str,
    authority: &AuthorityRequest,
) -> AuthorityGate {
    let mut authority = authority.clone();
    for _ in 0..MAX_HOLDER_DRIFT_ASKS {
        match raise_once(orch, actor, fence, request, verb, &authority).await {
            Raised::Gate(gate) => return gate,
            Raised::HolderDrifted => {
                let Some(run_id) = actor.principal.run_id.as_deref() else {
                    return AuthorityGate::Deny(HOLDER_DRIFT_REFUSAL.to_string());
                };
                match crate::authorization::holder::holder_facts_for_run(orch, run_id).await {
                    Ok(facts) => authority.facts.holder = Some(facts),
                    Err(error) => return AuthorityGate::Deny(format!("Denied: {error}")),
                }
            }
        }
    }
    AuthorityGate::Deny(format!(
        "Denied: {HOLDER_DRIFT_REFUSAL}, and it changed again each time it was asked; nothing \
         was granted."
    ))
}

const MAX_HOLDER_DRIFT_ASKS: usize = 3;

enum Raised {
    Gate(AuthorityGate),
    HolderDrifted,
}

async fn raise_once(
    orch: &Orchestrator,
    actor: &AuthorityActor,
    fence: Fence,
    request: &McpCallbackRequest,
    verb: &'static str,
    authority: &AuthorityRequest,
) -> Raised {
    let decision = match authorization::gate(actor, authority).await {
        Ok(decision) => decision,
        Err(error) => return Raised::Gate(AuthorityGate::Deny(format!("Denied: {error}"))),
    };

    let reason = match decision {
        AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. } => {
            return Raised::Gate(AuthorityGate::Allow)
        }
        AuthorityDecision::Forbidden(reason) => {
            return Raised::Gate(AuthorityGate::Deny(authorization::refusal_message(
                authority, reason,
            )))
        }
        AuthorityDecision::ApprovalRequired(reason) => reason,
    };

    if matches!(fence, Fence::Deny) {
        return Raised::Gate(AuthorityGate::Deny(format!(
            "{} This run is noninteractive (fence: deny), so there is no one to approve it.",
            authorization::refusal_message(authority, reason)
        )));
    }

    let Some(run_id) = actor.principal.run_id.clone() else {
        return Raised::Gate(AuthorityGate::Deny(authorization::refusal_message(
            authority, reason,
        )));
    };

    // WHY: a stable tool_use id lets the resume attach its synthetic result to the
    // verb call the agent is waiting on.
    let tool_use_id = request
        .tool_use_id
        .clone()
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let mut embedded = request.clone();
    embedded.run_id = Some(run_id.clone());
    embedded.tool_use_id = Some(tool_use_id.clone());

    let detail = AuthorityPromptDetail::new(
        verb,
        authority,
        reason,
        actor.principal.clone(),
        actor.audience.clone(),
        embedded,
    );
    let tool_input = match serde_json::to_value(&detail) {
        Ok(value) => value,
        Err(error) => {
            return Raised::Gate(AuthorityGate::Deny(format!(
                "Denied: could not describe the authority request: {error}"
            )))
        }
    };

    Raised::Gate(
        match await_permission_decision(
            orch,
            &run_id,
            &tool_use_id,
            verb,
            &tool_input,
            super::permission::Handoff::Unwatched,
        )
        .await
        {
            PermissionWait::Decided(response) => {
                if holder_drifted(&response) {
                    return Raised::HolderDrifted;
                }
                if let Some(error) = grant_error(&response) {
                    return Raised::Gate(AuthorityGate::Deny(format!(
                        "Approval could not be recorded, so it did not take effect: {error}. \
                         Nothing was changed; ask again."
                    )));
                }
                if response_is_allow(&response) {
                    AuthorityGate::Allow
                } else {
                    AuthorityGate::Deny(super::permission::denial_text(
                        &format!(
                            "{} (scope: {})",
                            authority.summary,
                            authority.scope.shorthand()
                        ),
                        &response,
                    ))
                }
            }
            PermissionWait::Suspended => AuthorityGate::Suspended,
            PermissionWait::Unavailable(error) => AuthorityGate::Unavailable(error),
            // WHY: only an executor-relayed fence wait is watched for withdrawal.
            PermissionWait::Withdrawn(cause) => AuthorityGate::Unavailable(cause.sentence().into()),
        },
    )
}

fn holder_drifted(response_json: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(response_json)
        .ok()
        .is_some_and(|value| value.get(super::permission::HOLDER_DRIFT_KEY).is_some())
}

fn grant_error(response_json: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(response_json)
        .ok()?
        .get(super::permission::GRANT_ERROR_KEY)?
        .as_str()
        .map(ToOwned::to_owned)
}

fn response_is_allow(response_json: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(response_json)
        .ok()
        .and_then(|value| {
            value
                .get("behavior")
                .and_then(|b| b.as_str())
                .map(|b| b == "allow")
        })
        .unwrap_or(false)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    pub fn grant_error(response_json: &str) -> Option<String> {
        super::grant_error(response_json)
    }

    pub fn response_is_allow(response_json: &str) -> bool {
        super::response_is_allow(response_json)
    }
}
