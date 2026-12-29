use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    ActorFacts, ContributionAct, ContributionDraft, FiledOperatorRequest, RequestAcceptance,
};
use cairn_common::upstream_base::UpstreamBase;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::requests::SettlementOutcome;
use futures_util::future::BoxFuture;

use super::{CheckedContribution, ContributionRef, CutOntoRef, CutSourceRef, ResolvedCut};
use crate::execution::filing::{ExecutionFiling, StartedExecution};
use crate::execution::recipe::LaunchIntent;
use crate::models::{BranchTarget, Continuity};
use crate::orchestrator::Orchestrator;
use crate::routes::TriggerClause;

pub trait UpstreamPort: Send + Sync {
    fn start(&self, orch: &Orchestrator) -> Result<(), String>;
    fn check<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_key: &'a str,
        issue: Option<i32>,
        named: &'a ContributionRef,
        branch: Option<BranchTarget>,
        continuity: Option<&'a Continuity>,
    ) -> BoxFuture<'a, Result<CheckedContribution, String>>;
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
    ) -> BoxFuture<'a, Result<ResolvedCut, String>>;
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
    ) -> BoxFuture<'a, Result<StartedExecution, String>>;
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
    ) -> BoxFuture<'a, Result<serde_json::Value, String>>;
    fn rearm_step<'a>(
        &'a self,
        orch: &'a Orchestrator,
        execution_id: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn freeze<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a CallbackRequest,
        filed_target: bool,
        act: Option<ContributionAct>,
        draft: Option<&'a ContributionDraft>,
    ) -> BoxFuture<'a, Result<String, String>>;
    fn filing_facts<'a>(
        &'a self,
        orch: &'a Orchestrator,
        target: &'a str,
        draft: Option<&'a ContributionDraft>,
    ) -> BoxFuture<'a, Result<ActorFacts, String>>;
    fn record_draft<'a>(
        &'a self,
        orch: &'a Orchestrator,
        filed: &'a FiledOperatorRequest,
        draft: &'a ContributionDraft,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn refuse_unready(&self, acceptance: &RequestAcceptance) -> Result<(), String>;
    fn request_settled<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request_id: &'a str,
        outcome: SettlementOutcome,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn requested_check<'a>(
        &'a self,
        orch: &'a Orchestrator,
        db: &'a LocalDb,
        project_id: &'a str,
        name: &'a str,
        revision: Option<&'a ConfigRevision>,
    ) -> BoxFuture<'a, Result<(String, ConfigRevision), String>>;
}
