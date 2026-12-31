use super::*;

pub type PublicationCoordination = cairn_fleet::coalescing::PublicationCoordination<
    cairn_fleet::check_adoptions::CheckConsumerGuard<()>,
>;
pub type PublicationRole =
    cairn_fleet::coalescing::PublicationRole<cairn_fleet::check_adoptions::CheckConsumerGuard<()>>;
pub type CoalescedDelivery = cairn_fleet::coalescing::CoalescedDelivery<()>;

pub struct PureVerdictBatchItem {
    pub manual_request_id: Option<String>,
    pub result_identity: cairn_domain::CheckResultIdentity,
    pub process: cairn_common::executor_protocol::ProcessBatchItem,
}

pub fn check_stream_id(tool_use_id: &str, index: usize) -> String {
    format!("{tool_use_id}:check-{index}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum CheckExecMode {
    Isolated,
    Shared,
}

#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckAdoptionResultShape {
    #[default]
    Batch,
    Single,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckConsumer {
    Requested,
    Write,
    TurnEnd,
    MainCadence,
}

impl CheckConsumer {
    #[doc(hidden)]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::Write => "write",
            Self::TurnEnd => "turn_end",
            Self::MainCadence => "main_cadence",
        }
    }

    pub const fn cadence(self) -> &'static str {
        match self {
            Self::Requested => "manual",
            Self::Write => "write",
            Self::TurnEnd => "review",
            Self::MainCadence => "main",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CheckProducer {
    pub consumer: CheckConsumer,
    pub consumer_ref: String,
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub batch: bool,
}

impl CheckProducer {
    pub const fn cadence(&self) -> &'static str {
        if self.batch {
            cairn_db::storage::check_promotions::BATCH_CADENCE
        } else {
            self.consumer.cadence()
        }
    }

    #[doc(hidden)]
    pub fn new(consumer: CheckConsumer, consumer_ref: impl Into<String>) -> Self {
        Self {
            consumer,
            consumer_ref: consumer_ref.into(),
            request_id: None,
            batch: false,
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "StoredCheckAdoptionRecordingPlan")]
pub struct CheckAdoptionRecordingPlan {
    pub producer: CheckProducer,
    #[serde(default)]
    pub result_shape: CheckAdoptionResultShape,
    pub plan: CheckPlan,
    pub evaluated_commit: String,
    pub governing_revision: cairn_config::project_source::ConfigRevision,
    pub tree_hash: String,
    pub input_hash: String,
    pub job_id: String,
    pub tool_use_id: String,
    // WHY: process environments may carry credentials; the journal keeps only
    // the verdict-environment hash.
    #[serde(skip)]
    pub verdict_environment: Vec<(String, String)>,
}

#[derive(serde::Deserialize)]
struct StoredCheckAdoptionRecordingPlan {
    producer: CheckProducer,
    #[serde(default)]
    result_shape: CheckAdoptionResultShape,
    plan: CheckPlan,
    evaluated_commit: String,
    governing_revision: Option<cairn_config::project_source::ConfigRevision>,
    defined_by_commit: Option<String>,
    tree_hash: String,
    input_hash: String,
    job_id: String,
    tool_use_id: String,
}

impl TryFrom<StoredCheckAdoptionRecordingPlan> for CheckAdoptionRecordingPlan {
    type Error = String;
    fn try_from(stored: StoredCheckAdoptionRecordingPlan) -> Result<Self, Self::Error> {
        use cairn_config::project_source::ConfigRevision;
        let legacy = stored
            .defined_by_commit
            .filter(|sha| !sha.is_empty())
            .map(ConfigRevision::InTreeCommit);
        let revision = match (stored.governing_revision, legacy) {
            (Some(typed), Some(legacy)) if typed != legacy => {
                return Err("contradictory check recording provenance".into());
            }
            (Some(typed), _) => typed,
            (None, Some(legacy)) => legacy,
            (None, None) => return Err("check recording has unknown governing provenance".into()),
        };
        let project = revision
            .workspace_commit()
            .map(|(project, _)| project)
            .unwrap_or("");
        revision.validate_for_project(project)?;
        Ok(Self {
            producer: stored.producer,
            result_shape: stored.result_shape,
            plan: stored.plan,
            evaluated_commit: stored.evaluated_commit,
            governing_revision: revision,
            tree_hash: stored.tree_hash,
            input_hash: stored.input_hash,
            job_id: stored.job_id,
            tool_use_id: stored.tool_use_id,
            verdict_environment: Vec::new(),
        })
    }
}

fn named_verdict_environment(
    plan: &CheckPlan,
    effective_env: &[(String, String)],
) -> Vec<(String, String)> {
    effective_env
        .iter()
        .filter(|(name, _)| plan.verdict_environment_names.contains(name))
        .cloned()
        .collect()
}

impl CheckAdoptionRecordingPlan {
    #[doc(hidden)]
    pub fn new(
        plan: &CheckPlan,
        coordinate: &crate::cache::SealedCheckCoordinate,
        job_id: &str,
        tool_use_id: &str,
        effective_env: &[(String, String)],
        producer: &CheckProducer,
    ) -> Self {
        Self {
            producer: producer.clone(),
            result_shape: CheckAdoptionResultShape::Batch,
            plan: plan.clone(),
            evaluated_commit: coordinate.evaluated_commit().to_string(),
            governing_revision: coordinate.governing_revision().clone(),
            tree_hash: coordinate.tree_hash().to_string(),
            input_hash: coordinate.input_hash().to_string(),
            job_id: job_id.to_string(),
            tool_use_id: tool_use_id.to_string(),
            verdict_environment: named_verdict_environment(plan, effective_env),
        }
    }

    pub fn bind_environment(&mut self, effective_env: &[(String, String)]) {
        self.verdict_environment = named_verdict_environment(&self.plan, effective_env);
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct PlannedCheckBatchItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explicit_executor_name: Option<String>,
    #[serde(default)]
    pub sealed_workspace_check: Option<cairn_common::executor_protocol::WorkspaceCheckConfig>,
    pub recording_plan: Option<CheckAdoptionRecordingPlan>,
    pub index: usize,
    pub name: String,
    pub input_hash: String,
    pub resource_identity: CheckResourceIdentityInput,
    pub command: String,
    pub stream_id: String,
    #[serde(skip)]
    pub env: Vec<(String, String)>,
    #[serde(skip)]
    pub transport: ContentTransport,
    pub verdict_environment_names: Vec<String>,
    pub timeout_ms: u64,
    pub executor: Option<ExecutorSelector>,
    pub verdict_platforms: Vec<String>,
    pub resource_class: CheckResourceClass,
    pub infra_scopes: InfraScopes,
    pub avoid_executor_ids: Vec<String>,
}

#[doc(hidden)]
pub type CheckGroupResults = HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>;

#[doc(hidden)]
pub type CheckGroupUnrecorded = std::collections::HashSet<usize>;

#[doc(hidden)]
pub type CheckGroupCompletion = Arc<
    dyn for<'a> Fn(
            &'a CheckGroupResults,
        ) -> futures_util::future::BoxFuture<'a, CheckGroupUnrecorded>
        + Send
        + Sync,
>;

#[doc(hidden)]
pub type CheckBatchSubmitted = Arc<
    dyn Fn(cairn_fleet::RequestIdentity) -> futures_util::future::BoxFuture<'static, ()>
        + Send
        + Sync,
>;

pub const OBSERVATION_WRITE_FAILED: &str = "the observation write failed: ";

#[derive(Clone)]
pub struct PlannedCheckRequest {
    pub producer: CheckProducer,
    pub project_id: String,
    pub repository: String,
    pub store_dir: std::path::PathBuf,
    pub sealed_commit: String,
    pub requesting_job_id: String,
    pub owner: cairn_common::executor_protocol::CellOwnerRef,
    pub priority: CellPriority,
    pub env: Vec<(String, String)>,
    pub item: PlannedCheckBatchItem,
    pub run_context: Option<RunContext>,
    pub status_board: Option<CheckStatusBoard>,
    pub on_complete: Option<CheckGroupCompletion>,
    pub seat: cairn_fleet::seat::CheckSeat,
    pub publication: Option<cairn_common::executor_protocol::PublicationCustody>,
}

impl PlannedCheckRequest {
    #[doc(hidden)]
    pub fn into_batch(self, mutation_policy: MutationPolicy) -> PlannedCheckBatchRequest {
        PlannedCheckBatchRequest {
            project_caches: None,
            producer: self.producer,
            project_id: self.project_id,
            repository: self.repository,
            store_dir: self.store_dir,
            sealed_commit: self.sealed_commit,
            requesting_job_id: self.requesting_job_id,
            owner: self.owner,
            priority: self.priority,
            env: self.env,
            items: vec![self.item],
            run_context: self.run_context,
            mutation_policy,
            status_board: self.status_board,
            on_submitted: None,
            on_group_complete: self.on_complete,
            seat: self.seat,
            publication: self.publication,
        }
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub struct PlannedCheckBatchRequest {
    pub project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
    pub producer: CheckProducer,
    pub project_id: String,
    pub repository: String,
    pub store_dir: std::path::PathBuf,
    pub sealed_commit: String,
    pub requesting_job_id: String,
    pub owner: cairn_common::executor_protocol::CellOwnerRef,
    pub priority: CellPriority,
    pub env: Vec<(String, String)>,
    pub items: Vec<PlannedCheckBatchItem>,
    pub run_context: Option<RunContext>,
    pub mutation_policy: MutationPolicy,
    pub status_board: Option<CheckStatusBoard>,
    pub on_submitted: Option<CheckBatchSubmitted>,
    pub on_group_complete: Option<CheckGroupCompletion>,
    pub seat: cairn_fleet::seat::CheckSeat,
    pub publication: Option<cairn_common::executor_protocol::PublicationCustody>,
}

impl PlannedCheckBatchRequest {
    pub fn explicit_executor_name(&self) -> Option<&str> {
        if self.producer.consumer != CheckConsumer::Requested
            || !matches!(
                self.seat,
                cairn_fleet::seat::CheckSeat::Ordinary | cairn_fleet::seat::CheckSeat::Deferred
            )
        {
            return None;
        }
        self.items
            .first()
            .and_then(|item| item.explicit_executor_name.as_deref())
            .filter(|name| {
                self.items
                    .iter()
                    .all(|item| item.explicit_executor_name.as_deref() == Some(*name))
            })
    }
}

#[doc(hidden)]
pub struct PlannedCheckBatchOutcome {
    pub results: HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>,
    pub request: Option<CellRequest>,
    pub delta: Option<cairn_common::executor_protocol::MutationDelta>,
    pub store_dir: Option<std::path::PathBuf>,
}

impl PlannedCheckBatchOutcome {
    #[doc(hidden)]
    pub fn failed(indices: Vec<usize>, failure: SubstrateFailure) -> Self {
        Self {
            results: indices
                .into_iter()
                .map(|index| {
                    (
                        index,
                        Err(CheckExecutionFailure::Substrate(failure.clone())),
                    )
                })
                .collect(),
            request: None,
            delta: None,
            store_dir: None,
        }
    }
}
