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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::authorization::{
        AuthorityAction, AuthorityAudience, AuthorityConstraint, AuthorityConstraintSet,
        AuthorityPlace, AuthorityPrincipal, AuthorityProvenance, AuthorityScope,
    };

    fn grant(lifetime: AuthorityLifetime, principal: AuthorityPrincipal) -> AuthorityGrant {
        AuthorityGrant {
            id: "g".into(),
            scope: AuthorityScope::new(
                AuthorityPlace::WorkspaceSettings {
                    workspace_id: "default".into(),
                    section: "tools".into(),
                },
                AuthorityAction::Write,
            ),
            principal,
            audience: AuthorityAudience::workspace("default"),
            lifetime,
            constraints: AuthorityConstraintSet::default(),
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".into(),
                ..Default::default()
            },
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn run_principal(run: &str) -> AuthorityPrincipal {
        AuthorityPrincipal {
            node_uri: Some(format!("cairn://p/demo/1/1/{run}")),
            run_id: Some(run.into()),
            ..Default::default()
        }
    }

    fn run(run: &str) -> Revoker {
        Revoker {
            run_id: Some(run.into()),
            node_uri: Some(format!("cairn://p/demo/1/1/{run}")),
            actor: None,
            acting_thread: None,
        }
    }

    fn thread_run(run: &str, thread: &str) -> Revoker {
        Revoker {
            acting_thread: Some(thread.into()),
            ..self::run(run)
        }
    }

    fn thread_bound(lifetime: AuthorityLifetime, thread: &str) -> AuthorityGrant {
        let mut grant = grant(lifetime, run_principal("run-a"));
        grant.constraints = AuthorityConstraintSet::new(vec![AuthorityConstraint::ActingThread {
            thread_id: thread.into(),
        }]);
        grant
    }

    #[test]
    fn a_thread_bound_grant_is_its_threads() {
        for lifetime in anchored().into_iter().chain([AuthorityLifetime::Standing]) {
            let anchored = !matches!(lifetime, AuthorityLifetime::Standing);
            let grant = thread_bound(lifetime, "t-judgment");
            assert_eq!(
                check_holder("g", &grant, &thread_run("run-z", "t-judgment")),
                Ok(())
            );
            check_holder("g", &grant, &thread_run("run-b", "t-ui")).unwrap_err();
            assert_eq!(
                check_holder("g", &grant, &run("run-a")).is_ok(),
                anchored,
                "a standing grant's run is provenance, not a holder"
            );
            assert!(check_holder("g", &grant, &Revoker::default()).is_err());
        }
    }

    fn client(id: &str) -> PrincipalRef {
        PrincipalRef::External {
            provider: "cairn".into(),
            namespace: "served-api-client".into(),
            id: id.into(),
        }
    }

    fn anchored() -> [AuthorityLifetime; 3] {
        [
            AuthorityLifetime::Once {
                request_id: "req".into(),
            },
            AuthorityLifetime::Turn {
                turn_id: "turn".into(),
            },
            AuthorityLifetime::Session {
                session_id: "session".into(),
            },
        ]
    }

    #[test]
    fn a_run_revokes_its_own_once_turn_and_session_grants() {
        for lifetime in anchored() {
            let grant = grant(lifetime, run_principal("run-a"));
            assert_eq!(check_holder("g", &grant, &run("run-a")), Ok(()));
        }
    }

    #[test]
    fn another_run_is_refused_and_told_whose_grant_it_is() {
        for lifetime in anchored() {
            let grant = grant(lifetime, run_principal("run-a"));
            check_holder("g", &grant, &run("run-b")).unwrap_err();
        }
    }

    #[test]
    fn an_unbound_standing_grant_is_refused_to_every_caller() {
        let grant = grant(AuthorityLifetime::Standing, run_principal("run-a"));
        for caller in [run("run-a"), run("run-b"), Revoker::default()] {
            check_holder("g", &grant, &caller).unwrap_err();
        }
        assert!(check_holder("g", &grant, &Revoker::default())
            .unwrap_err()
            .contains("This caller is a caller with no run"));
    }

    #[test]
    fn an_actor_bound_standing_grant_is_its_actors_alone() {
        let grant = grant(
            AuthorityLifetime::Standing,
            AuthorityPrincipal {
                actor: Some(client("cli_dig")),
                ..Default::default()
            },
        );
        let dig = Revoker {
            actor: Some(client("cli_dig")),
            ..Default::default()
        };
        let sitrep = Revoker {
            actor: Some(client("cli_sitrep")),
            ..Default::default()
        };
        assert_eq!(check_holder("g", &grant, &dig), Ok(()));
        check_holder("g", &grant, &sitrep).unwrap_err();
        assert!(check_holder("g", &grant, &run("run-a")).is_err());
    }

    #[test]
    fn an_anchored_grant_with_no_run_is_the_operators() {
        let grant = grant(
            AuthorityLifetime::Session {
                session_id: "s".into(),
            },
            AuthorityPrincipal::default(),
        );
        assert!(check_holder("g", &grant, &Revoker::default()).is_err());
    }
}
