use cairn_common::authorization::{
    AuthorityAudience, AuthorityConstraint, AuthorityConstraintSet, AuthorityContext,
    AuthorityGrant, AuthorityLifetime, AuthorityPlace, AuthorityPrincipal, AuthorityProvenance,
    AuthorityRequest, AuthorityScope,
};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::standing_grant::{GrantHolder, HolderFacts};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::authority::{self as store, NewAuthorizationEvent};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use super::holder::issue_facts_conn;
use super::WORKSPACE_ID;

const DELEGATION_ISSUER: &str = "thread_delegation";

pub(crate) const NOT_A_CHILD: &str =
    "Refused: a thread delegates only to its own child issues (an issue whose nearest thread ancestor is this thread). Make the issue a child of this thread first.";

pub async fn validate_child_conn(
    conn: &TrackedConnection,
    project_id: &str,
    thread_id: &str,
    issue_id: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT project_id FROM issues WHERE id = ?1",
            params![issue_id],
        )
        .await?;
    let issue_project = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    let issue_project =
        issue_project.ok_or_else(|| DbError::internal("Refused: no such issue."))?;
    if issue_project != project_id {
        return Err(DbError::internal(
            "Refused: the issue is in another project.",
        ));
    }
    let issue = issue_facts_conn(conn, issue_id).await?;
    if issue.resolved {
        return Err(DbError::internal(
            "Refused: the issue is resolved, so nothing can be granted to it.",
        ));
    }
    let Some(parent) = issue
        .parent_thread
        .filter(|parent| parent.thread_id == thread_id)
    else {
        return Err(DbError::internal(NOT_A_CHILD));
    };
    if !parent.active {
        return Err(DbError::internal(
            "Refused: a closed thread delegates nothing; reopen it first.",
        ));
    }
    Ok(())
}

pub fn holder_context(facts: &HolderFacts) -> AuthorityContext {
    AuthorityContext {
        audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
        run_id: Some(facts.run_id.clone()),
        ..Default::default()
    }
}

pub fn matches_standing(
    grant: &AuthorityGrant,
    request: &AuthorityRequest,
    context: &AuthorityContext,
    at: i64,
) -> bool {
    matches!(grant.lifetime, AuthorityLifetime::Standing)
        && grant.principal.actor.is_none()
        && grant.matches(request, context, at)
}

pub async fn honored(
    grants_db: &LocalDb,
    grant: &AuthorityGrant,
    request: &AuthorityRequest,
    context: &AuthorityContext,
    at: i64,
) -> Result<bool, String> {
    if !matches_standing(grant, request, context, at) {
        return Ok(false);
    }
    store::sources_live(grants_db, grant, at)
        .await
        .map_err(|error| format!("could not read authority grants: {error}"))
}

pub(crate) struct DelegationIssuer {
    pub(crate) holder: GrantHolder,
    pub(crate) by: (PrincipalRef, AppearanceSnapshot),
    pub(crate) at: i64,
}

impl DelegationIssuer {
    pub(crate) fn prepare(
        &self,
        scope: AuthorityScope,
        modes: Option<Vec<cairn_common::authorization::AuthorityMutation>>,
        sources: &[String],
        summary: String,
    ) -> (AuthorityGrant, NewAuthorizationEvent) {
        let (principal, appearance) = &self.by;
        let (node_uri, run_id) = match principal {
            PrincipalRef::Agent { node, run_id } => (Some(node.clone()), run_id.clone()),
            _ => (None, None),
        };
        let mut constraints = vec![AuthorityConstraint::Holder {
            holder: self.holder.clone(),
        }];
        if let Some(modes) = modes {
            constraints.push(AuthorityConstraint::MutationModes { modes });
        }
        let audience = AuthorityAudience::workspace(WORKSPACE_ID);
        let grant = AuthorityGrant {
            id: uuid::Uuid::new_v4().to_string(),
            scope,
            principal: AuthorityPrincipal::default(),
            audience: audience.clone(),
            lifetime: AuthorityLifetime::Standing,
            constraints: AuthorityConstraintSet::new(constraints),
            provenance: AuthorityProvenance {
                issuer: DELEGATION_ISSUER.to_string(),
                decision_actor: Some(principal.clone()),
                appearance_snapshot: Some(appearance.clone()),
                node_uri: node_uri.clone(),
                delegated_from: sources.to_vec(),
                ..Default::default()
            },
            created_at: self.at,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        };
        let event = NewAuthorizationEvent {
            scope: grant.scope.clone(),
            mutation: None,
            summary,
            outcome: "grant_delegated".to_string(),
            reason: DELEGATION_ISSUER.to_string(),
            principal: AuthorityPrincipal {
                node_uri,
                run_id: run_id.clone(),
                actor: Some(principal.clone()),
                ..Default::default()
            },
            audience,
            run_id,
            request_uri: None,
            grant_id: Some(grant.id.clone()),
            decision_actor: Some(principal.clone()),
            appearance_snapshot: Some(appearance.clone()),
            request_acceptance: None,
            slot_use: None,
            decided_at: self.at,
        };
        (grant, event)
    }
}

pub fn prepare_thread_db_grant(
    scope: AuthorityScope,
    issue_id: &str,
    by: (PrincipalRef, AppearanceSnapshot),
    at: i64,
) -> Result<(AuthorityGrant, NewAuthorizationEvent), String> {
    let AuthorityPlace::ThreadDbRows {
        project_id,
        thread_id,
        table,
    } = &scope.place
    else {
        return Err("expected a thread database row scope".into());
    };
    if project_id.is_empty()
        || thread_id.is_empty()
        || table.trim().is_empty()
        || scope != AuthorityScope::thread_db_rows(project_id, thread_id, table)
        || &by.0 != by.1.principal()
    {
        return Err("invalid thread database row scope or attribution".into());
    }
    let issuer = DelegationIssuer {
        holder: GrantHolder::Issue {
            project_id: project_id.clone(),
            issue_id: issue_id.to_string(),
            under_thread: Some(thread_id.clone()),
        },
        by,
        at,
    };
    let summary = format!("delegate row writes in {table} to issue {issue_id}");
    Ok(issuer.prepare(scope, None, &[], summary))
}
