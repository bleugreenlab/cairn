use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use cairn_checks::contract::{CommitChecksContract, CommitChecksContractError};
use cairn_checks::host::{
    CadenceSource, ChecksHost, DefaultCapture, Host, IncidentFiling, LaneDispatch, LaneFacts,
    LaneRequest, LaneResult, SealedLane,
};
use cairn_checks::incident_evidence::{IncidentDraft, IncidentLink};
use cairn_checks::main_cadence::restart_streaks::RestartStamp;
use cairn_checks::main_cadence::{cadence_owner, CadenceSlots};
use cairn_common::executor_protocol::ExecutorSelector;
use cairn_config::project_settings::ProjectSettingsFile;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::db::DbState;
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::services::Services;
use cairn_core_base::storage::check_lane_adoptions::Claim;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_platform::stack::BoxFuture;

use crate::config::project_source_context::ProjectSourceContext;
use crate::execution::checks::manual::capture_of;
use crate::execution::checks::{
    execute_adopted_check_item, execute_check_contract, CheckAdoptionRecordingPlan, CheckConsumer,
    CheckContractSnapshot, CheckProducer, CheckRunProducer, CheckRunTarget,
    ManualConfiguredCheckResult,
};
use crate::execution::main_incidents_store;
use crate::fleet::SelectionFleetInternal as _;
use crate::messages::reporters::MAIN_CADENCE;
use crate::orchestrator::Orchestrator;

struct CadenceHost {
    orch: Orchestrator,
}

impl Orchestrator {
    pub fn checks_host(&self) -> Host {
        Arc::new(CadenceHost { orch: self.clone() })
    }
}

pub(crate) fn restart_stamp() -> Option<RestartStamp> {
    crate::orchestrator::wakes::current_boot().map(|boot| RestartStamp {
        build_id: boot.build_id.clone(),
        source_commit: boot.source_commit.clone(),
    })
}

impl ChecksHost for CadenceHost {
    fn dbs(&self) -> &DbState {
        &self.orch.db
    }

    fn fleet(&self) -> &cairn_fleet::Fleet<()> {
        &self.orch.fleet
    }

    fn services(&self) -> &Services {
        &self.orch.services
    }

    fn slots(&self) -> &Mutex<CadenceSlots> {
        &self.orch.main_cadence
    }

    fn config_dir(&self) -> &Path {
        &self.orch.config_dir
    }

    fn jj_binary_path(&self) -> &str {
        &self.orch.jj_binary_path
    }

    fn installation_authorship(&self) -> DbResult<IssueAuthorship> {
        cairn_core_base::issues::authorship::installation_machine_authorship(
            self.orch.anon_device_manager.device_id(),
            self.orch.services.clock.now(),
        )
    }

    fn boot(&self) -> Option<RestartStamp> {
        restart_stamp()
    }

    fn filing(&self) -> &dyn IncidentFiling {
        &IssueFiling
    }

    fn project_source<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CadenceSource>, String>> {
        Box::pin(async move {
            let home = self.orch.config_dir.clone();
            let context = ProjectSourceContext::load_in(db, &home, project_id).await?;
            Ok(Box::new(ProjectCadenceSource { context, home }) as Box<dyn CadenceSource>)
        })
    }

    fn checks_contract<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        object_repository: &'a Path,
        commit: &'a str,
        revision: &'a ConfigRevision,
    ) -> BoxFuture<'a, Result<CommitChecksContract, CommitChecksContractError>> {
        Box::pin(crate::execution::checks::load_checks_contract_at_revision(
            db,
            &self.orch.config_dir,
            project_id,
            object_repository,
            commit,
            revision,
        ))
    }

    fn note_config_commit(&self, project_id: &str) {
        crate::project_services::supervisor::note_config_commit(&self.orch, project_id);
    }

    fn refresh_default_branch<'a>(
        &'a self,
        project_id: &'a str,
        repo_root: &'a Path,
        default_branch: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(refresh_default_branch(
            &self.orch,
            project_id,
            repo_root,
            default_branch,
        ))
    }

    fn capture_default<'a>(
        &'a self,
        project_id: &'a str,
        repo_root: &'a Path,
        repository: &'a Path,
        default_branch: &'a str,
    ) -> BoxFuture<'a, Result<DefaultCapture, String>> {
        Box::pin(async move {
            let captured = crate::runs::branch::capture_default_check_revision(
                &self.orch,
                project_id,
                repo_root,
                repository,
                default_branch,
            )
            .await
            .map_err(|error| error.to_string())?;
            Ok(DefaultCapture {
                capture: capture_of(&captured),
                commit_id: captured.commit_id,
            })
        })
    }

    fn resolve_lane<'a>(
        &'a self,
        db: Arc<LocalDb>,
        request: LaneRequest<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn SealedLane>, String>> {
        Box::pin(async move {
            let LaneRequest {
                context,
                lane,
                placement,
                cache_scope,
            } = request;
            let mut contract = crate::execution::checks::resolve_check_contract_at_revision(
                &self.orch,
                db.clone(),
                CheckRunTarget {
                    job_id: cadence_owner(context.project_id),
                    project_id: context.project_id.to_string(),
                    project_key: context.project_key.to_string(),
                    repository_path: context.repo_path.to_string(),
                    attribution_target: context.default_branch.to_string(),
                    attribution_commit: None,
                },
                context.commit.to_string(),
                Some(context.governing_revision),
                &lane.check,
                Some(&placement),
                cairn_fleet::check_declaration::RequestedSelection::Full,
            )
            .await?;
            crate::execution::checks::attach_integration_cache_capture(
                &self.orch,
                &db,
                &mut contract,
                &cache_scope,
                context.cache_capture.cloned(),
            )
            .await?;
            Ok(seal_lane(&self.orch, db, contract))
        })
    }

    fn recorded_revision(&self, claim: &Claim, index: usize) -> Result<ConfigRevision, String> {
        let recording = claim
            .recording_plans
            .get(index)
            .ok_or("cadence adoption has no recording plan")?;
        serde_json::from_value::<CheckAdoptionRecordingPlan>(recording.clone())
            .map(|plan| plan.governing_revision)
            .map_err(|e| format!("invalid cadence recording plan: {e}"))
    }

    fn record_adopted<'a>(
        &'a self,
        db: Arc<LocalDb>,
        claim: &'a Claim,
        index: usize,
    ) -> BoxFuture<'a, Result<LaneResult, String>> {
        Box::pin(async move {
            execute_adopted_check_item(&self.orch, db, claim, index)
                .await
                .map(lane_result)
        })
    }

    fn candidates_held(
        &self,
        selector: Option<&ExecutorSelector>,
        verdict_platforms: &[String],
    ) -> bool {
        self.orch
            .fleet
            .check_candidates_intentionally_held(selector, verdict_platforms, &[])
    }

    fn reconcile_parked_lanes<'a>(&'a self, project_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.orch
                .parked_review_lanes
                .reconcile(&self.orch, project_id, None)
                .await;
        })
    }

    fn recheck_compile_holds<'a>(&'a self, project_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let _ = crate::execution::checks_base_compile::recheck_compile_holds(
                &self.orch,
                Some(project_id),
                None,
            )
            .await;
        })
    }

    fn append_notice<'a>(
        &'a self,
        db: &'a LocalDb,
        thread_id: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            crate::messages::delivery::append_thread_message(
                &self.orch,
                db,
                thread_id,
                crate::messages::delivery::ThreadSender::System {
                    name: MAIN_CADENCE.name,
                    uri: MAIN_CADENCE.uri,
                },
                content,
                MAIN_CADENCE.urgency,
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        })
    }

    fn append_passive_notice<'a>(
        &'a self,
        db: &'a LocalDb,
        thread_id: &'a str,
        key: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(append_passive_notice(
            &self.orch, db, thread_id, key, content,
        ))
    }

    fn issue_has_live_work<'a>(&'a self, issue_id: &'a str) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            crate::issues::status::live_work_for_issue(&self.orch, issue_id)
                .await
                .map(|work| !work.is_empty())
        })
    }

    fn close_issue<'a>(&'a self, issue_id: &'a str) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            crate::issues::status::update_status(
                &self.orch,
                issue_id,
                "closed",
                crate::issues::status::ResolutionActor::System,
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        })
    }
}

#[doc(hidden)]
pub struct IssueFiling;

impl IncidentFiling for IssueFiling {
    fn ingest<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        drafts: Vec<IncidentDraft>,
        authorship: IssueAuthorship,
        now: i64,
    ) -> BoxFuture<'a, DbResult<Vec<IncidentLink>>> {
        Box::pin(main_incidents_store::ingest(
            db, project_id, drafts, authorship, now,
        ))
    }

    fn drain_pending<'a>(
        &'a self,
        db: &'a LocalDb,
        now: i64,
    ) -> BoxFuture<'a, DbResult<Vec<IncidentLink>>> {
        Box::pin(main_incidents_store::drain_pending(db, now))
    }
}

struct ProjectCadenceSource {
    context: ProjectSourceContext,
    home: PathBuf,
}

impl CadenceSource for ProjectCadenceSource {
    fn workspace_sha(&self) -> Option<&str> {
        self.context
            .workspace
            .as_ref()
            .map(|snapshot| snapshot.sha())
    }

    fn checkout(&self) -> &Path {
        &self.context.checkout
    }

    fn stored_default_branch(&self) -> String {
        self.context.stored_default_branch()
    }

    fn effective_live_default_branch(&self) -> Result<String, String> {
        self.context.effective_live_default_branch(&self.home)
    }

    fn settings_in_force(&self) -> Result<ProjectSettingsFile, String> {
        self.context.live_config(&self.home)?.settings_in_force()
    }
}

struct ContractLane {
    orch: Orchestrator,
    db: Arc<LocalDb>,
    contract: CheckContractSnapshot,
    facts: LaneFacts,
}

#[doc(hidden)]
pub fn seal_lane(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    contract: CheckContractSnapshot,
) -> Box<dyn SealedLane> {
    let facts = LaneFacts {
        input_hash: contract.context.input_hash.clone(),
        tree_hash: contract.context.tree_hash.clone(),
        placement: contract.placement.clone(),
        min_interval_ms: contract.cadence_min_interval_ms(),
        inputs_reusable: contract.context.cacheable,
    };
    Box::new(ContractLane {
        orch: orch.clone(),
        db,
        contract,
        facts,
    })
}

impl SealedLane for ContractLane {
    fn facts(&self) -> &LaneFacts {
        &self.facts
    }

    fn execute(
        self: Box<Self>,
        dispatch: LaneDispatch,
    ) -> BoxFuture<'static, Result<LaneResult, String>> {
        Box::pin(async move {
            let producer = CheckRunProducer {
                identity: CheckProducer::new(
                    CheckConsumer::MainCadence,
                    dispatch.purpose.to_string(),
                ),
                tool_use_id: dispatch.stream,
                node_kind: dispatch.node_kind,
                owner_job_id: None,
                adopt: None,
                seat: cairn_fleet::seat::CheckSeat::Cadence {
                    purpose: dispatch.purpose,
                    standing_from_unix_ms: dispatch.standing_from_unix_ms,
                },
            };
            #[cfg(any(test, feature = "test-utils"))]
            dispatched::record(&self.orch, &self.contract, &producer, dispatch.retry);
            execute_check_contract(
                &self.orch,
                self.db,
                self.contract,
                producer,
                dispatch.retry,
                Arc::new(|_| {}),
            )
            .await
            .map(lane_result)
        })
    }
}

fn lane_result(result: ManualConfiguredCheckResult) -> LaneResult {
    LaneResult {
        observation_id: result.observation_id,
        no_verdict: result.no_verdict,
        left_running: result.left_running,
        cancelled: result.cancelled,
        consumer_guard: result.consumer_guard,
        exit_code: result.exit_code,
        not_recorded: result.not_recorded,
    }
}

async fn append_passive_notice(
    orch: &Orchestrator,
    db: &LocalDb,
    thread_id: &str,
    key: &str,
    content: &str,
) -> Result<bool, String> {
    let (thread_id, key, line) = (thread_id.to_string(), key.to_string(), content.to_string());
    let written = db
        .write(move |conn| {
            let (thread_id, key, line) = (thread_id.clone(), key.clone(), line.clone());
            Box::pin(async move {
                let job = crate::threads::ensure_thread_session_conn(conn, &thread_id, None).await?;
                let mut rows = conn
                    .query(
                        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
                        cairn_db::turso::params![job.as_str()],
                    )
                    .await?;
                let run = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                let Some(run) = run else {
                    return Ok(false);
                };
                cairn_attention::direct::insert_reporter_direct_push_conn(
                    conn,
                    &job,
                    &run,
                    MAIN_CADENCE.name,
                    &line,
                    crate::models::DeliveryUrgency::Passive,
                    Some(&key),
                )
                .await?;
                Ok(true)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if written {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "messages", "action": "insert"}),
        );
        orch.notifier.emit_change("attention_pushes");
    }
    Ok(written)
}

async fn refresh_default_branch(
    orch: &Orchestrator,
    project_id: &str,
    repo_root: &Path,
    default_branch: &str,
) -> Result<(), String> {
    if orch.services.git.remote_get_url(repo_root).is_err() {
        return Ok(());
    }
    crate::orchestrator::base_branch_sync::fetch_origin_serialized(
        orch,
        repo_root,
        default_branch,
        Some(crate::orchestrator::base_branch_sync::FetchRecord {
            project_id,
            source: crate::orchestrator::base_branch_sync::Source::Fetch,
        }),
    )
    .await
    .map_err(|error| format!("fetch failed: {error}"))?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_root);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let reservation = orch
        .reserve_branches(
            &store,
            &[default_branch],
            "main cadence canonical refresh",
            crate::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await?;
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Background,
            "main cadence canonical refresh",
        )
        .await;
    let _phase = guard.phase("main cadence canonical refresh");
    orch.refuse_foreign_reservations(&guard, Some(&reservation))?;
    let preserved = crate::orchestrator::branch_recovery::preserved_import_bookmarks(
        orch,
        &store,
        &[default_branch],
        &format!("Refreshing `{default_branch}` from origin for the main cadence"),
    )
    .await?;
    let jj = jj.preserving_import_bookmarks(preserved);
    cairn_core_base::jj::ensure_store_initialized_with_default(
        &jj,
        &store,
        repo_root,
        Some(default_branch),
    )
    .map_err(|error| format!("store init failed: {error}"))?;
    guard
        .branch_write_permit(
            &db,
            &reservation,
            project_id,
            default_branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await?;
    let (reconcile_store, reconcile_branch) = (store.clone(), default_branch.to_string());
    let (guard, outcome) = orch
        .bracket_store_mutation(
            guard,
            Some(&reservation),
            db.clone(),
            project_id,
            move || {
                cairn_core_base::jj::reconcile_tracked_bookmark(
                    &jj,
                    &reconcile_store,
                    &reconcile_branch,
                )
                .map_err(|error| format!("bookmark reconcile failed: {error}"))
            },
        )
        .await?;
    crate::projects::crud::reconcile_recorded_default_branch(
        orch,
        &db,
        project_id,
        default_branch,
        &guard,
    )
    .await;
    drop(guard);
    crate::orchestrator::stranded_checkout::observe_default(
        orch,
        project_id,
        default_branch,
        &outcome,
    )
    .await;
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod dispatched {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct Dispatched {
        pub consumer: &'static str,
        pub purpose: String,
        pub whole_suite: bool,
        pub retry: bool,
        pub inputs: String,
    }

    static DISPATCHED: Mutex<Vec<(PathBuf, Dispatched)>> = Mutex::new(Vec::new());

    pub(super) fn record(
        orch: &Orchestrator,
        contract: &CheckContractSnapshot,
        producer: &CheckRunProducer,
        retry: bool,
    ) {
        DISPATCHED.lock().unwrap().push((
            orch.config_dir.clone(),
            Dispatched {
                consumer: producer.identity.consumer.as_str(),
                purpose: producer.identity.consumer_ref.clone(),
                whole_suite: contract.related.is_none(),
                retry,
                inputs: contract.context.input_hash.clone(),
            },
        ));
    }

    pub fn take(orch: &Orchestrator) -> Vec<Dispatched> {
        let mut all = DISPATCHED.lock().unwrap();
        let (mine, rest): (Vec<_>, Vec<_>) =
            all.drain(..).partition(|(dir, _)| dir == &orch.config_dir);
        *all = rest;
        mine.into_iter().map(|(_, dispatched)| dispatched).collect()
    }
}
