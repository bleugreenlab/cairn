//! The engine's entry points into pull-request actions.

use std::collections::HashMap;

use futures_util::future::BoxFuture;

use super::resolution::{MergePrecondition, PrResolutionAttribution};
use crate::models::{ActionRun, PrCache};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

/// What opening (or updating) a pull request did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrOpened {
    /// The pull request's URL, or `local://<branch>` for a project without an
    /// origin.
    pub url: String,
    /// The head the publication carried, read back from it; for a project
    /// without an origin, the sealed head the step read. The PR step records
    /// it as the producer's submission (`merge_requests::submission`).
    pub published_head: Option<String>,
}

pub trait PrPort: Send + Sync {
    fn handle_pr_node<'a>(
        &'a self,
        orch: &'a Orchestrator,
        action_run: &'a ActionRun,
        inputs: HashMap<String, serde_json::Value>,
    ) -> BoxFuture<'a, Result<PrOpened, String>>;

    #[allow(clippy::too_many_arguments)]
    fn open_pr_for_job<'a>(
        &'a self,
        orch: &'a Orchestrator,
        db: &'a LocalDb,
        producing_job_id: &'a str,
        project_id: &'a str,
        issue_id: Option<&'a str>,
        branch_name: &'a str,
        base_branch: Option<&'a str>,
        title: &'a str,
        body: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PrOpened, String>>;

    fn refresh_pr_for_job<'a>(
        &'a self,
        orch: &'a Orchestrator,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<PrCache, String>>;

    fn merge_pr_for_job<'a>(
        &'a self,
        orch: &'a Orchestrator,
        job_id: &'a str,
        merge_method: Option<String>,
        attribution: Option<PrResolutionAttribution>,
        precondition: Option<MergePrecondition>,
    ) -> BoxFuture<'a, Result<String, String>>;

    fn close_pr_for_job<'a>(
        &'a self,
        orch: &'a Orchestrator,
        job_id: &'a str,
        attribution: Option<PrResolutionAttribution>,
    ) -> BoxFuture<'a, Result<String, String>>;

    fn pr_publish_input_revision<'a>(
        &'a self,
        orch: &'a Orchestrator,
        action_run: &'a ActionRun,
    ) -> BoxFuture<'a, Result<Option<String>, String>>;

    fn observe_external_resolutions<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        branch: &'a str,
    ) -> BoxFuture<'a, ()>;
}
