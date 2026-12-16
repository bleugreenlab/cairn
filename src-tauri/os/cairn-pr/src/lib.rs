//! Implements the engine's pull-request surface contract.

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::LocalDb;
use cairn_core::merge_requests::port::{PrOpened, PrPort};
use cairn_core::merge_requests::resolution::{MergePrecondition, PrResolutionAttribution};
use cairn_core::models::{ActionRun, PrCache};
use futures_util::future::BoxFuture;
use std::collections::HashMap;

mod action_node;
pub mod actions;
pub mod close;
#[cfg(test)]
mod landed_wave_tests;
mod opening;
mod publication;

pub use opening::resolve_artifact_pr_context;

pub struct PrHost;

/// Settle approved base merges whose outcome a crash or an unreachable
/// provider left open: once now, then on a slow cadence. A merge still
/// being driven in this process is left to its own call.
pub fn spawn_approved_merge_reconcile(orch: &Orchestrator) {
    const RECONCILE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(600);
    // What waits on GitHub settles beside what waits on a landing: held
    // create-pr versions, nodes told when GitHub answers, and `pr` nodes
    // whose publication could not reach it.
    crate::actions::forge_wait::spawn_forge_settlement(orch.clone());
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(RECONCILE_INTERVAL);
        loop {
            interval.tick().await;
            crate::actions::reconcile_approved_merges(&orch).await;
            crate::actions::reconcile_pending_landings(&orch).await;
        }
    });
}

impl PrPort for PrHost {
    fn handle_pr_node<'a>(
        &'a self,
        orch: &'a Orchestrator,
        action_run: &'a ActionRun,
        inputs: HashMap<String, serde_json::Value>,
    ) -> BoxFuture<'a, Result<PrOpened, String>> {
        Box::pin(async move {
            action_node::handle_pr_node(orch, action_run, inputs)
                .await
                .inspect_err(|error| {
                    if cairn_core::github::reachability::ForgeUnreachable::from_command_failure(
                        error,
                    )
                    .is_some()
                    {
                        crate::actions::forge_wait::arm();
                    }
                })
        })
    }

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
    ) -> BoxFuture<'a, Result<PrOpened, String>> {
        Box::pin(action_node::open_pr_for_job(
            orch,
            db,
            producing_job_id,
            project_id,
            issue_id,
            branch_name,
            base_branch,
            title,
            body,
        ))
    }

    fn refresh_pr_for_job<'a>(
        &'a self,
        orch: &'a Orchestrator,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<PrCache, String>> {
        Box::pin(crate::actions::refresh_pr_for_job(orch, job_id))
    }

    fn merge_pr_for_job<'a>(
        &'a self,
        orch: &'a Orchestrator,
        job_id: &'a str,
        merge_method: Option<String>,
        attribution: Option<PrResolutionAttribution>,
        precondition: Option<MergePrecondition>,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(crate::actions::merge_pr_for_job(
            orch,
            job_id,
            merge_method,
            attribution,
            precondition,
        ))
    }

    fn close_pr_for_job<'a>(
        &'a self,
        orch: &'a Orchestrator,
        job_id: &'a str,
        attribution: Option<PrResolutionAttribution>,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(close::close_pr_for_job(orch, job_id, attribution))
    }

    fn pr_publish_input_revision<'a>(
        &'a self,
        orch: &'a Orchestrator,
        action_run: &'a ActionRun,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(action_node::pr_publish_input_revision(orch, action_run))
    }

    fn observe_external_resolutions<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        branch: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(crate::actions::refresh::observe_external_resolutions(
            orch, project_id, branch,
        ))
    }
}

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_test_identity() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        let mut ports = cairn_core::surface_testing::tripwires();
        ports.pr = std::sync::Arc::new(PrHost);
        cairn_core::surface_testing::install_surface_ports(ports);
    }
}
