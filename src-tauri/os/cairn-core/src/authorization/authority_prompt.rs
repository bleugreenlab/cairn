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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::authorization::{
        AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityScope, ToolKind,
    };
    fn detail() -> AuthorityPromptDetail {
        AuthorityPromptDetail {
            queue_move_ask: false,
            queue_move_owner: None,
            kind: AUTHORITY_KIND.to_string(),
            verb: "write".to_string(),
            act: None,
            authority: AuthorityRequest::new(
                AuthorityScope::new(
                    AuthorityPlace::Tool {
                        workspace_id: "default".to_string(),
                        kind: ToolKind::McpServer,
                        canonical_name: "linear".to_string(),
                    },
                    AuthorityAction::Write,
                ),
                AuthorityMutation::Create,
                "install workspace MCP server 'linear'".to_string(),
            ),
            reason: AuthorityReason::WorkspaceToolCapability,
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace("default"),
            request: McpCallbackRequest::default(),
            minted: BTreeMap::new(),
        }
    }

    fn bucket_card(
        issue_resolved: bool,
    ) -> (
        AuthorityPromptDetail,
        cairn_common::standing_grant::HolderFacts,
    ) {
        use cairn_common::bucket_place::{BucketAct, BucketPlace};
        use cairn_common::standing_grant::{HolderFacts, HolderIssue, ParentThread};
        let facts = HolderFacts {
            project_id: "p".into(),
            run_id: "r-node".into(),
            thread_id: None,
            issue: Some(HolderIssue {
                issue_id: "i-9612".into(),
                resolved: issue_resolved,
                parent_thread: Some(ParentThread {
                    thread_id: "t-ui".into(),
                    active: true,
                }),
            }),
        };
        let place = BucketPlace::new("p", "t-storage", "b", vec!["runs".into()]).unwrap();
        let request =
            AuthorityRequest::bucket(&place, BucketAct::Read, facts.clone(), "read".into())
                .unwrap();
        let detail = AuthorityPromptDetail::new(
            "read",
            &request,
            AuthorityReason::BucketAccess,
            AuthorityPrincipal::default(),
            AuthorityAudience::workspace("default"),
            McpCallbackRequest::default(),
        );
        (detail, facts)
    }

    #[test]
    fn a_bucket_answer_mints_the_frozen_set_or_nothing_once_the_holder_drifted() {
        let (card, facts) = bucket_card(false);
        let standing = AuthorityLifetimeKind::Standing;
        let frozen = card.minted.get(&standing).cloned().unwrap();
        assert!(matches!(
            frozen.holder(),
            Some(cairn_common::standing_grant::GrantHolder::Issue { issue_id, under_thread: None, .. })
                if issue_id == "i-9612"
        ));
        assert_eq!(
            card.minted_for_answer(Some(facts.clone()), standing)
                .unwrap(),
            Some(frozen)
        );
        let (_, resolved) = bucket_card(true);
        assert_eq!(
            card.minted_for_answer(Some(resolved), standing)
                .unwrap_err(),
            HOLDER_DRIFT_REFUSAL
        );
        let parsed = parse_authority_detail(&serde_json::to_string(&card).unwrap()).unwrap();
        assert_eq!(parsed.minted, card.minted);
        assert_eq!(detail().minted_for_answer(None, standing).unwrap(), None);
    }

    #[test]
    fn authority_detail_round_trips_and_carries_its_scope() {
        let json = serde_json::to_string(&detail()).unwrap();
        let parsed = parse_authority_detail(&json).expect("parses as authority");
        assert_eq!(
            parsed.scope_shorthand(),
            "workspace/default/tool/mcp/linear:write"
        );
        assert_eq!(parsed.reason, AuthorityReason::WorkspaceToolCapability);
    }
    #[test]
    fn an_authority_request_never_parses_as_a_fence_crossing() {
        let json = serde_json::to_string(&detail()).unwrap();
        assert!(super::super::permission::parses_as_crossing(&json).is_none());
    }
    #[test]
    fn a_fence_crossing_never_parses_as_an_authority_request() {
        let crossing = serde_json::json!({
            "kind": "external_host_write",
            "verb": "write",
            "descriptor": "/etc/hosts",
            "summary": "write an external host path: /etc/hosts",
            "request": McpCallbackRequest::default(),
        })
        .to_string();
        assert!(parse_authority_detail(&crossing).is_none());
    }
    #[test]
    fn an_allow_whose_grant_failed_to_persist_is_not_read_as_an_allow() {
        let ordinary = serde_json::json!({"behavior": "allow"}).to_string();
        assert!(response_is_allow(&ordinary));
        assert!(grant_error(&ordinary).is_none());

        let failed = serde_json::json!({
            "behavior": "allow",
            "grantError": "could not record authority grant: disk full",
        })
        .to_string();
        assert!(response_is_allow(&failed));
        assert_eq!(
            grant_error(&failed).as_deref(),
            Some("could not record authority grant: disk full")
        );
    }
}
