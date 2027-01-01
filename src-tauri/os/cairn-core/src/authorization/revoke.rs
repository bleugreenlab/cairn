use cairn_common::authorization::{AuthorityGrant, AuthorityLifetime};
use cairn_common::identity::PrincipalRef;

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

pub const OPERATOR_REVOKE_SURFACE: &str = "Settings → Grants in the Cairn desktop app";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantHolder {
    Run {
        run_id: String,
        node_uri: Option<String>,
    },
    Actor(PrincipalRef),
    Thread {
        thread_id: String,
        run_id: Option<String>,
    },
    Operator,
}

impl GrantHolder {
    pub fn of(grant: &AuthorityGrant) -> Self {
        if let Some(thread_id) = grant.constraints.acting_thread() {
            let run_id = match &grant.lifetime {
                AuthorityLifetime::Standing => None,
                AuthorityLifetime::Once { .. }
                | AuthorityLifetime::Turn { .. }
                | AuthorityLifetime::Session { .. } => grant
                    .principal
                    .run_id
                    .clone()
                    .filter(|run_id| !run_id.is_empty()),
            };
            return GrantHolder::Thread {
                thread_id: thread_id.to_string(),
                run_id,
            };
        }
        match &grant.lifetime {
            AuthorityLifetime::Standing => match &grant.principal.actor {
                Some(actor) => GrantHolder::Actor(actor.clone()),
                None => GrantHolder::Operator,
            },
            AuthorityLifetime::Once { .. }
            | AuthorityLifetime::Turn { .. }
            | AuthorityLifetime::Session { .. } => match grant.principal.run_id.as_deref() {
                Some(run_id) if !run_id.is_empty() => GrantHolder::Run {
                    run_id: run_id.to_string(),
                    node_uri: grant.principal.node_uri.clone(),
                },
                _ => GrantHolder::Operator,
            },
        }
    }

    pub fn describe(&self) -> String {
        match self {
            GrantHolder::Run {
                run_id,
                node_uri: Some(node),
            } => format!("{node} (run {run_id})"),
            GrantHolder::Run {
                run_id,
                node_uri: None,
            } => format!("run {run_id}"),
            GrantHolder::Actor(actor) => describe_principal(actor),
            GrantHolder::Thread { thread_id, .. } => format!("thread {thread_id}"),
            GrantHolder::Operator => "the operator (a workspace-wide standing grant)".to_string(),
        }
    }
}

pub fn describe_principal(principal: &PrincipalRef) -> String {
    match principal {
        PrincipalRef::Human {
            issuer, subject, ..
        } => format!("person {subject} ({issuer})"),
        PrincipalRef::Agent { node, .. } => node.clone(),
        PrincipalRef::Machine { device_id } => format!("machine {device_id}"),
        PrincipalRef::External {
            provider,
            namespace,
            id,
        } => format!("{provider} {namespace} {id}"),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Revoker {
    pub run_id: Option<String>,
    pub node_uri: Option<String>,
    pub actor: Option<PrincipalRef>,
    pub acting_thread: Option<String>,
}

impl Revoker {
    pub async fn resolve(orch: &Orchestrator, request: &McpCallbackRequest) -> Self {
        match super::resolve_actor(orch, request).await {
            Some(actor) => Revoker {
                run_id: actor.principal.run_id,
                node_uri: actor.principal.node_uri,
                actor: actor.principal.actor,
                acting_thread: orch.resources().asking_thread_id(orch, request).await,
            },
            None => Revoker::default(),
        }
    }

    pub fn label(&self) -> String {
        match (&self.node_uri, &self.run_id, &self.actor) {
            (Some(node), Some(run), _) => format!("{node} (run {run})"),
            (None, Some(run), _) => format!("run {run}"),
            (_, None, Some(actor)) => describe_principal(actor),
            _ => "a caller with no run".to_string(),
        }
    }

    pub fn holds(&self, holder: &GrantHolder) -> bool {
        match holder {
            GrantHolder::Run { run_id, .. } => self.run_id.as_deref() == Some(run_id.as_str()),
            GrantHolder::Actor(actor) => self.actor.as_ref() == Some(actor),
            GrantHolder::Thread { thread_id, run_id } => {
                self.acting_thread.as_ref() == Some(thread_id)
                    || run_id
                        .as_deref()
                        .is_some_and(|run_id| self.run_id.as_deref() == Some(run_id))
            }
            GrantHolder::Operator => false,
        }
    }
}

pub fn check_holder(
    grant_label: &str,
    grant: &AuthorityGrant,
    revoker: &Revoker,
) -> Result<(), String> {
    let holder = GrantHolder::of(grant);
    if revoker.holds(&holder) {
        return Ok(());
    }
    Err(match holder {
        GrantHolder::Operator => format!(
            "Refused: authority grant '{grant_label}' is held by {}, so only the operator may \
             revoke it, at {OPERATOR_REVOKE_SURFACE}. This caller is {}.",
            holder.describe(),
            revoker.label()
        ),
        _ => format!(
            "Refused: authority grant '{grant_label}' is held by {}, not by this caller ({}). \
             A principal revokes only the grants it holds; the operator revokes any grant at \
             {OPERATOR_REVOKE_SURFACE}.",
            holder.describe(),
            revoker.label()
        ),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperatorRevokeRefusal {
    NotFound,
    NotActive(&'static str),
    Storage(String),
}

impl std::fmt::Display for OperatorRevokeRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OperatorRevokeRefusal::NotFound => write!(f, "No authority grant has that id."),
            OperatorRevokeRefusal::NotActive(status) => write!(
                f,
                "That grant is already {status}, so there is nothing to revoke."
            ),
            OperatorRevokeRefusal::Storage(error) => write!(f, "{error}"),
        }
    }
}

pub async fn revoke_as_operator(
    db: &LocalDb,
    grant_id: &str,
    operator: &str,
) -> Result<AuthorityGrant, OperatorRevokeRefusal> {
    let stored = cairn_core_base::resource_support::grants::stored_grant_id(grant_id);
    let grant = super::get_grant(db, &stored)
        .await
        .map_err(OperatorRevokeRefusal::Storage)?
        .ok_or(OperatorRevokeRefusal::NotFound)?;
    let at = chrono::Utc::now().timestamp();
    if grant.is_spent(at) {
        return Err(OperatorRevokeRefusal::NotActive(grant.status(at)));
    }
    if !super::revoke_grant(db, &stored, Some(operator))
        .await
        .map_err(OperatorRevokeRefusal::Storage)?
    {
        return Err(OperatorRevokeRefusal::NotActive("revoked"));
    }
    super::get_grant(db, &stored)
        .await
        .map_err(OperatorRevokeRefusal::Storage)?
        .ok_or(OperatorRevokeRefusal::NotFound)
}
