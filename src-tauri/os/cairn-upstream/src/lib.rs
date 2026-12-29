use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    ActorFacts, ContributionAct, ContributionDraft, FiledOperatorRequest, RequestAcceptance,
};
use cairn_common::upstream_base::UpstreamBase;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::requests::SettlementOutcome;
use futures_util::future::BoxFuture;

use cairn_core::execution::filing::{ExecutionFiling, StartedExecution};
use cairn_core::execution::recipe::LaunchIntent;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{BranchTarget, Continuity};
use cairn_core::routes::TriggerClause;
use cairn_core::upstream::{
    CheckedContribution, ContributionRef, CutOntoRef, CutSourceRef, ResolvedCut, UpstreamPort,
};

mod activity;
pub mod cut;
pub mod filing;
#[doc(hidden)]
pub mod gh;
#[doc(hidden)]
pub mod github;
pub mod ledger;
pub mod poll;
pub mod refresh;
pub mod render;
pub mod requests;
pub mod stack;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

pub struct UpstreamHost;

impl UpstreamPort for UpstreamHost {
    fn start(&self, orch: &Orchestrator) -> Result<(), String> {
        requests::install(orch)
    }

    fn check<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_key: &'a str,
        issue: Option<i32>,
        named: &'a ContributionRef,
        branch: Option<BranchTarget>,
        continuity: Option<&'a Continuity>,
    ) -> BoxFuture<'a, Result<CheckedContribution, String>> {
        Box::pin(filing::check(
            orch,
            project_key,
            issue,
            named,
            branch,
            continuity,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_cut<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_key: &'a str,
        named: &'a [CutSourceRef],
        onto: Option<&'a CutOntoRef>,
        branch: Option<BranchTarget>,
        continuity: Option<&'a Continuity>,
        contribution: bool,
    ) -> BoxFuture<'a, Result<ResolvedCut, String>> {
        Box::pin(cut::resolve(
            orch,
            project_key,
            named,
            onto,
            branch,
            continuity,
            contribution,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn file<'a>(
        &'a self,
        orch: &'a Orchestrator,
        filer: &'a CallbackRequest,
        project_key: &'a str,
        number: i32,
        checked: CheckedContribution,
        filing: ExecutionFiling,
        continuity: Option<Continuity>,
        intent: LaunchIntent,
        after: Vec<TriggerClause>,
    ) -> BoxFuture<'a, Result<StartedExecution, String>> {
        Box::pin(filing::file(
            orch,
            filer,
            project_key,
            number,
            checked,
            filing,
            continuity,
            intent,
            after,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_step<'a>(
        &'a self,
        orch: &'a Orchestrator,
        db: &'a LocalDb,
        producing_job_id: &'a str,
        project_id: &'a str,
        issue_id: Option<&'a str>,
        branch: &'a str,
        base: &'a UpstreamBase,
        title: &'a str,
        body: Option<&'a str>,
    ) -> BoxFuture<'a, Result<serde_json::Value, String>> {
        Box::pin(async move {
            cut::publish_step(
                orch,
                db,
                producing_job_id,
                project_id,
                issue_id,
                branch,
                base,
                title,
                body,
            )
            .await
            .map(|step| step.output())
        })
    }

    fn rearm_step<'a>(
        &'a self,
        orch: &'a Orchestrator,
        execution_id: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(cut::rearm_contribution_step(orch, execution_id))
    }

    fn freeze<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a CallbackRequest,
        filed_target: bool,
        act: Option<ContributionAct>,
        draft: Option<&'a ContributionDraft>,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(requests::freeze(orch, request, filed_target, act, draft))
    }

    fn filing_facts<'a>(
        &'a self,
        orch: &'a Orchestrator,
        target: &'a str,
        draft: Option<&'a ContributionDraft>,
    ) -> BoxFuture<'a, Result<ActorFacts, String>> {
        Box::pin(requests::filing_facts(orch, target, draft))
    }

    fn record_draft<'a>(
        &'a self,
        orch: &'a Orchestrator,
        filed: &'a FiledOperatorRequest,
        draft: &'a ContributionDraft,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(requests::record_draft(orch, filed, draft))
    }

    fn refuse_unready(&self, acceptance: &RequestAcceptance) -> Result<(), String> {
        if let Some(open) = &acceptance.upstream_contribution_open {
            requests::open::refuse_unready(open)?;
        }
        if let Some(act) = &acceptance.upstream_contribution {
            requests::refuse_unready(act)?;
        }
        Ok(())
    }

    fn request_settled<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request_id: &'a str,
        outcome: SettlementOutcome,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(requests::open::request_settled(orch, request_id, outcome))
    }

    fn requested_check<'a>(
        &'a self,
        orch: &'a Orchestrator,
        db: &'a LocalDb,
        project_id: &'a str,
        name: &'a str,
        revision: Option<&'a ConfigRevision>,
    ) -> BoxFuture<'a, Result<(String, ConfigRevision), String>> {
        Box::pin(requests::open::requested_check(
            orch, db, project_id, name, revision,
        ))
    }
}

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
