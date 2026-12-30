use std::sync::Arc;

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::protocol::CallbackRequest;
use cairn_core_base::run_context::{self, AuthenticatedAgent};

use super::{now_ms, BucketError, BucketHost, RunAuthority};

#[derive(Clone, PartialEq, Eq)]
pub struct ExecutorRelayBinding {
    pub executor_id: String,
    pub generation: u64,
    pub runner_context_id: String,
    pub run_id: String,
}

impl std::fmt::Debug for ExecutorRelayBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutorRelayBinding")
            .field("executor_id", &self.executor_id)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

tokio::task_local! {
    static EXECUTOR_RELAY: ExecutorRelayBinding;
}

pub async fn scope_executor_relay<F: std::future::Future>(
    binding: ExecutorRelayBinding,
    work: F,
) -> F::Output {
    EXECUTOR_RELAY.scope(binding, work).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunAttribution {
    pub run_id: String,
    pub job_id: String,
    pub issue_uri: Option<String>,
    pub acting_thread_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BucketActor {
    principal: PrincipalRef,
    appearance: AppearanceSnapshot,
    run: Option<RunAttribution>,
    authority: Option<Arc<dyn RunAuthority>>,
    operator: bool,
    executor_relay: Option<ExecutorRelayBinding>,
}

impl BucketActor {
    pub async fn from_request(
        host: &dyn BucketHost,
        request: &CallbackRequest,
    ) -> Result<Self, BucketError> {
        if request.is_desktop_operator() {
            return Self::from_operator(host, request);
        }
        if request.row_write_origin().is_some()
            || request.speaks_for_no_run()
            || request.run_id.as_deref().is_none_or(str::is_empty)
        {
            return Err(not_an_actor());
        }
        let agent = run_context::authenticated_agent(host.dbs(), request)
            .await
            .map_err(BucketError::Refused)?;
        let authority = host.run_authority(request).await.ok_or_else(|| {
            BucketError::Refused("the calling run's authority could not be resolved".into())
        })?;
        let mut actor = Self::from_agent(host, &agent, authority).await?;
        actor.executor_relay = EXECUTOR_RELAY
            .try_with(Clone::clone)
            .ok()
            .filter(|binding| request.run_id.as_deref() == Some(binding.run_id.as_str()));
        Ok(actor)
    }

    async fn from_agent(
        host: &dyn BucketHost,
        agent: &AuthenticatedAgent,
        authority: Arc<dyn RunAuthority>,
    ) -> Result<Self, BucketError> {
        let (principal, appearance) = agent.appearance(now_ms()).map_err(BucketError::Refused)?;
        let db = cairn_core_base::routing::routing_db_for_id(host.dbs(), &agent.run_id)
            .await
            .map_err(|error| BucketError::Unavailable(error.to_string()))?;
        let context = run_context::lookup_run_by_id(&db, &agent.run_id)
            .await
            .map_err(BucketError::Refused)?;
        let service = matches!(
            context.agent_config_id.as_deref(),
            Some("service" | "action")
        ) || host.is_service_run(&agent.run_id);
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
            executor_relay: None,
        })
    }

    pub fn from_operator(
        host: &dyn BucketHost,
        request: &CallbackRequest,
    ) -> Result<Self, BucketError> {
        if !request.is_desktop_operator() {
            return Err(not_an_actor());
        }
        let origin = host
            .installation_authorship()
            .map_err(BucketError::Unavailable)?;
        Ok(Self {
            principal: origin.author,
            appearance: origin.appearance,
            run: None,
            authority: None,
            operator: true,
            executor_relay: None,
        })
    }

    pub(crate) fn authority(&self) -> Option<&dyn RunAuthority> {
        self.authority.as_deref()
    }

    pub fn executor_relay(&self) -> Option<&ExecutorRelayBinding> {
        self.executor_relay.as_ref()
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

    #[doc(hidden)]
    pub fn is_same_caller(&self, other: &Self) -> bool {
        match (&self.run, &other.run) {
            (Some(mine), Some(theirs)) => {
                !mine.run_id.is_empty()
                    && !mine.job_id.is_empty()
                    && mine.run_id == theirs.run_id
                    && mine.job_id == theirs.job_id
                    && self.principal == other.principal
                    && !self.operator
                    && !other.operator
            }
            (None, None) => self.operator && other.operator,
            _ => false,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn with_run_ids(mut self, run_id: &str, job_id: &str) -> Self {
        if let Some(run) = self.run.as_mut() {
            run.run_id = run_id.to_string();
            run.job_id = job_id.to_string();
        }
        self
    }

    #[doc(hidden)]
    pub fn principal_json(&self) -> String {
        serde_json::to_string(&self.principal).unwrap_or_default()
    }

    pub(crate) fn is_principal(&self, stored: &str) -> bool {
        serde_json::from_str::<PrincipalRef>(stored)
            .is_ok_and(|principal| principal == self.principal)
    }

    pub(crate) fn appearance_json(&self) -> String {
        serde_json::to_string(&self.appearance).unwrap_or_default()
    }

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
