use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{
    CellRequest, ExecutorSelector, ProcessBatchItem, ProjectPlacementRequirements,
    WorkspaceCheckConfig,
};
use cairn_config::project_settings::{ExecutionProjectPolicy, ProjectSettingsFile};
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::db::DbState;
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::run_context::RunContext;
use cairn_core_base::services::Services;
use cairn_core_base::storage::check_lane_adoptions::Claim;
use cairn_core_base::storage::{DbResult, LocalDb};
use cairn_domain::CheckResultIdentity;
use cairn_fleet::check_adoptions::CheckConsumerGuard;
use cairn_fleet::eligibility::PlacementScope;
use cairn_fleet::execution_lifetime::{
    CancelCause, ExecutedRequest, LeftRunningAttempt, PlacementStop,
};
use cairn_fleet::occupancy::MachineOccupancy;
use cairn_fleet::purpose::PurposeKey;
use cairn_fleet::seat::CheckSeat;
use cairn_platform::stack::BoxFuture;

use crate::base_attribution::JobCoords;
use crate::cadence_rows::CadenceLane;
use crate::check_placement::{CheckPlacementOverride, EffectiveCheckPlacement};
use crate::contract::{
    CheckCapture, CommitChecksContract, CommitChecksContractError, ManualCheckNoVerdict,
};
use crate::incident_evidence::{IncidentDraft, IncidentLink};
use crate::lint_baseline::InTreeContract;
use crate::main_cadence::restart_streaks::RestartStamp;
use crate::main_cadence::{CadenceSlots, PassContext};
use crate::outcome::CheckOutcome;
use crate::run::batch::CoalescedDelivery;
use cairn_fleet::check_declaration::PureVerdictBatchItem;

// WHY: a trait object, never a type parameter. Generic cadence functions would be compiled again
// inside cairn-core, whose compile memory this crate exists to keep down.
pub type Host = Arc<dyn ChecksHost>;

pub trait ChecksHost: Send + Sync {
    fn dbs(&self) -> &DbState;
    fn fleet(&self) -> &cairn_fleet::Fleet<()>;
    fn services(&self) -> &Services;
    fn slots(&self) -> &Mutex<CadenceSlots>;
    fn config_dir(&self) -> &Path;
    fn jj_binary_path(&self) -> &str;
    fn installation_authorship(&self) -> DbResult<IssueAuthorship>;
    fn boot(&self) -> Option<RestartStamp>;
    fn filing(&self) -> &dyn IncidentFiling;

    fn project_source<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CadenceSource>, String>>;
    fn checks_contract<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        object_repository: &'a Path,
        commit: &'a str,
        revision: &'a ConfigRevision,
    ) -> BoxFuture<'a, Result<CommitChecksContract, CommitChecksContractError>>;
    fn note_config_commit(&self, project_id: &str);

    fn refresh_default_branch<'a>(
        &'a self,
        project_id: &'a str,
        repo_root: &'a Path,
        default_branch: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn capture_default<'a>(
        &'a self,
        project_id: &'a str,
        repo_root: &'a Path,
        repository: &'a Path,
        default_branch: &'a str,
    ) -> BoxFuture<'a, Result<DefaultCapture, String>>;

    fn resolve_lane<'a>(
        &'a self,
        db: Arc<LocalDb>,
        request: LaneRequest<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn SealedLane>, String>>;
    fn recorded_revision(&self, claim: &Claim, index: usize) -> Result<ConfigRevision, String>;
    fn record_adopted<'a>(
        &'a self,
        db: Arc<LocalDb>,
        claim: &'a Claim,
        index: usize,
    ) -> BoxFuture<'a, Result<LaneResult, String>>;
    fn candidates_held(
        &self,
        selector: Option<&ExecutorSelector>,
        verdict_platforms: &[String],
    ) -> bool;

    fn reconcile_parked_lanes<'a>(&'a self, project_id: &'a str) -> BoxFuture<'a, ()>;
    fn recheck_compile_holds<'a>(&'a self, project_id: &'a str) -> BoxFuture<'a, ()>;
    fn append_notice<'a>(
        &'a self,
        db: &'a LocalDb,
        thread_id: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn append_passive_notice<'a>(
        &'a self,
        db: &'a LocalDb,
        thread_id: &'a str,
        key: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>>;
    fn issue_has_live_work<'a>(&'a self, issue_id: &'a str) -> BoxFuture<'a, Result<bool, String>>;
    fn close_issue<'a>(&'a self, issue_id: &'a str) -> BoxFuture<'a, Result<(), String>>;

    fn handle(&self) -> Host;
    fn spawn_detached(&self, task: BoxFuture<'static, ()>);
    fn lock_store_for_check_refs<'a>(
        &'a self,
        store_dir: &'a Path,
    ) -> BoxFuture<'a, Box<dyn StoreLock>>;

    fn submit_pure_verdict<'a>(
        &'a self,
        identity: CheckResultIdentity,
        request: CellRequest,
    ) -> BoxFuture<'a, CoalescedDelivery>;
    fn submit_pure_verdict_check<'a>(
        &'a self,
        request: CellRequest,
        item: PureVerdictBatchItem,
        run_context: Option<RunContext>,
        board: Option<Arc<dyn cairn_fleet::CheckProgress>>,
        seat: CheckSeat,
    ) -> BoxFuture<'a, CoalescedDelivery>;
    fn submit_write_check_batch<'a>(
        &'a self,
        request: CellRequest,
        items: Vec<ProcessBatchItem>,
        run_context: Option<RunContext>,
        board: Option<Arc<dyn cairn_fleet::CheckProgress>>,
        stop: Option<&'a PlacementStop>,
    ) -> BoxFuture<'a, ExecutedRequest>;
    fn project_requirements(
        &self,
        project_id: &str,
        project_path: &Path,
    ) -> Result<ProjectPlacementRequirements, String>;
    fn project_requirements_under(
        &self,
        project_id: &str,
        policy: &ExecutionProjectPolicy,
        project_path: &Path,
    ) -> ProjectPlacementRequirements;
    fn occupancy_for(&self, scope: PlacementScope<'_>) -> MachineOccupancy;

    fn build_service(&self) -> BuildServiceReport;
    fn report_compile_cache_corruption(&self, evidence: &str) -> Vec<PathBuf>;

    fn invalidate_project_check_results(&self, project_id: &str);
    fn observation_recorded(&self, project_id: &str, observation_id: &str);
    fn set_turn_end_check_request_id(&self, job_id: &str, check: String, request_id: String);

    fn job_coords<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<JobCoords>, String>>;
    fn attribute_review_compile<'a>(
        &'a self,
        red: ReviewCompile<'a>,
    ) -> BoxFuture<'a, Option<CheckOutcome>>;
    fn request_placement_stop(&self, request_id: &str) -> Option<Arc<PlacementStop>>;
    fn requested_upstream_check<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        name: &'a str,
        revision: Option<&'a ConfigRevision>,
    ) -> BoxFuture<'a, Result<(String, ConfigRevision), String>>;

    fn checks_contract_at_commit<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        object_repository: &'a Path,
        commit: &'a str,
    ) -> BoxFuture<'a, Result<CommitChecksContract, CommitChecksContractError>>;
    fn seal_workspace_command<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        object_repository: &'a Path,
        commit: &'a str,
    ) -> BoxFuture<'a, Result<Option<WorkspaceCheckConfig>, String>>;
    fn unsealed_config_readable<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn in_tree_contract(&self) -> InTreeContract;
}

pub trait StoreLock: Send {
    fn phase(&self, name: String) -> Box<dyn Send>;
}

pub struct BuildServiceReport {
    pub failure: Option<String>,
    pub advisory: Option<String>,
    pub diagnostic: serde_json::Value,
}

pub struct ReviewCompile<'a> {
    pub db: Arc<LocalDb>,
    pub job_id: &'a str,
    pub project_id: &'a str,
    pub commit: &'a str,
    pub attempt: &'a str,
    pub check_name: &'a str,
    pub input_hash: &'a str,
    pub platform: &'a str,
    pub output: &'a str,
    pub publication: Option<&'a str>,
}

pub trait IncidentFiling: Send + Sync {
    fn ingest<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        drafts: Vec<IncidentDraft>,
        authorship: IssueAuthorship,
        now: i64,
    ) -> BoxFuture<'a, DbResult<Vec<IncidentLink>>>;
    fn drain_pending<'a>(
        &'a self,
        db: &'a LocalDb,
        now: i64,
    ) -> BoxFuture<'a, DbResult<Vec<IncidentLink>>>;
}

pub trait CadenceSource: Send + Sync {
    fn workspace_sha(&self) -> Option<&str>;
    fn checkout(&self) -> &Path;
    fn stored_default_branch(&self) -> String;
    fn effective_live_default_branch(&self) -> Result<String, String>;
    fn settings_in_force(&self) -> Result<ProjectSettingsFile, String>;

    fn is_workspace(&self) -> bool {
        self.workspace_sha().is_some()
    }
}

pub struct DefaultCapture {
    pub commit_id: String,
    pub capture: CheckCapture,
}

pub struct LaneRequest<'a> {
    pub context: &'a PassContext<'a>,
    pub lane: &'a CadenceLane,
    pub placement: CheckPlacementOverride,
    pub cache_scope: String,
}

#[derive(Clone, Debug)]
pub struct LaneFacts {
    pub input_hash: String,
    pub tree_hash: String,
    pub placement: EffectiveCheckPlacement,
    pub min_interval_ms: Option<i64>,
    pub inputs_reusable: bool,
}

pub trait SealedLane: Send + Sync {
    fn facts(&self) -> &LaneFacts;
    fn execute(
        self: Box<Self>,
        dispatch: LaneDispatch,
    ) -> BoxFuture<'static, Result<LaneResult, String>>;
}

pub struct LaneDispatch {
    pub purpose: PurposeKey,
    pub stream: String,
    pub node_kind: String,
    pub standing_from_unix_ms: u64,
    pub retry: bool,
}

pub struct LaneResult {
    pub observation_id: Option<String>,
    pub no_verdict: Option<ManualCheckNoVerdict>,
    pub left_running: Option<LeftRunningAttempt>,
    pub cancelled: Option<CancelCause>,
    pub consumer_guard: Option<Arc<CheckConsumerGuard<()>>>,
    pub exit_code: Option<i32>,
    pub not_recorded: Option<String>,
}
