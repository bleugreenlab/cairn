//! Who a bucket call is, resolved from the caller's credentials alone.
//!
//! A [`BucketActor`] is built only from an authenticated agent run (its
//! principal and appearance, its job, the issue and thread its job acts for)
//! or from the verified desktop operator. A caller that is neither (a request
//! naming no run, a page or service row write, an unverified local process or
//! an outside API client) is refused, never taken for the operator. No
//! service method accepts provenance as an argument: a binding's run, job,
//! issue and commit are always the actor's own.

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};

use crate::authorization::{self, AuthorityActor};
use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_core_base::run_context::{self, AuthenticatedAgent};

use super::{now_ms, BucketError};

/// The run behind an agent actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunAttribution {
    pub run_id: String,
    pub job_id: String,
    /// The issue the run's job acts for, through any depth of tasks.
    pub issue_uri: Option<String>,
    /// The thread the run acts for: its session, or a task beneath it at any
    /// depth. `None` for an issue's run and for a service run.
    pub acting_thread_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BucketActor {
    principal: PrincipalRef,
    appearance: AppearanceSnapshot,
    run: Option<RunAttribution>,
    authority: Option<AuthorityActor>,
    operator: bool,
}

impl BucketActor {
    /// The actor behind `request`: the verified desktop operator, or the
    /// authenticated run it carries. Everything else is refused.
    pub async fn from_request(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
    ) -> Result<Self, BucketError> {
        if request.is_desktop_operator() {
            return Self::from_operator(orch, request);
        }
        if request.row_write_origin().is_some()
            || request.speaks_for_no_run()
            || request.run_id.as_deref().is_none_or(str::is_empty)
        {
            return Err(not_an_actor());
        }
        let agent = run_context::authenticated_agent(&orch.db, request)
            .await
            .map_err(BucketError::Refused)?;
        let authority = authorization::resolve_actor(orch, request)
            .await
            .ok_or_else(|| {
                BucketError::Refused("the calling run's authority could not be resolved".into())
            })?;
        Self::from_agent(orch, &agent, authority).await
    }

    /// The actor for an authenticated agent run.
    async fn from_agent(
        orch: &Orchestrator,
        agent: &AuthenticatedAgent,
        authority: AuthorityActor,
    ) -> Result<Self, BucketError> {
        let (principal, appearance) = agent.appearance(now_ms()).map_err(BucketError::Refused)?;
        let db = cairn_core_base::routing::routing_db_for_id(&orch.db, &agent.run_id)
            .await
            .map_err(|error| BucketError::Unavailable(error.to_string()))?;
        let context = run_context::lookup_run_by_id(&db, &agent.run_id)
            .await
            .map_err(BucketError::Refused)?;
        // A service acts under its own authority, never as its thread's
        // session, so it does not act for the thread here.
        let service = matches!(
            context.agent_config_id.as_deref(),
            Some("service" | "action")
        ) || orch.project_services.runs.get(&agent.run_id).is_some();
        let job_id = agent.job_id.clone();
        let (issue_uri, owning) = db
            .read(move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    use cairn_db::lineage;
                    let issue_uri = match lineage::issue_for_job_conn(conn, &job_id).await? {
                        Some(issue_id) => Some(lineage::issue_uri_conn(conn, &issue_id).await?),
                        None => None,
                    };
                    let owning = lineage::owning_thread_conn(conn, &job_id).await?;
                    Ok((issue_uri, owning))
                })
            })
            .await?;
        Ok(Self {
            principal,
            appearance,
            run: Some(RunAttribution {
                run_id: agent.run_id.clone(),
                job_id: agent.job_id.clone(),
                issue_uri,
                acting_thread_id: owning.filter(|_| !service).map(|owning| owning.thread_id),
            }),
            authority: Some(authority),
            operator: false,
        })
    }

    /// The verified desktop operator behind `request`, attributed to this
    /// installation's machine. Refused for any other caller.
    pub fn from_operator(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
    ) -> Result<Self, BucketError> {
        if !request.is_desktop_operator() {
            return Err(not_an_actor());
        }
        let origin =
            crate::routes::installation_machine_origin(orch).map_err(BucketError::Unavailable)?;
        Ok(Self {
            principal: origin.author,
            appearance: origin.appearance,
            run: None,
            authority: None,
            operator: true,
        })
    }

    pub(crate) fn authority(&self) -> Option<&AuthorityActor> {
        self.authority.as_ref()
    }

    pub fn principal(&self) -> &PrincipalRef {
        &self.principal
    }

    pub fn appearance(&self) -> &AppearanceSnapshot {
        &self.appearance
    }

    pub(crate) fn run(&self) -> Option<&RunAttribution> {
        self.run.as_ref()
    }

    pub(crate) fn job_id(&self) -> Option<&str> {
        self.run.as_ref().map(|run| run.job_id.as_str())
    }

    pub fn acting_thread_id(&self) -> Option<&str> {
        self.run.as_ref()?.acting_thread_id.as_deref()
    }

    pub(crate) fn is_operator(&self) -> bool {
        self.operator
    }

    pub(crate) fn principal_json(&self) -> String {
        serde_json::to_string(&self.principal).unwrap_or_default()
    }

    pub(crate) fn appearance_json(&self) -> String {
        serde_json::to_string(&self.appearance).unwrap_or_default()
    }

    /// What this actor is, for a refusal: its node, or the operator.
    pub(crate) fn describe(&self) -> String {
        match &self.principal {
            PrincipalRef::Agent { node, .. } => node.clone(),
            _ if self.operator => "the desktop operator".into(),
            other => serde_json::to_string(other).unwrap_or_default(),
        }
    }
}

fn not_an_actor() -> BucketError {
    BucketError::Refused(
        "bucket calls come from an authenticated agent run or the verified desktop operator; this caller is neither, and a caller that names no run is never treated as the operator"
            .into(),
    )
}
