use cairn_common::executor_protocol::{
    PlacementRejection, PlacementRejectionReason, ProjectPlacementRequirements, RepositoryLocator,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

enum PreparationWrite {
    Record {
        executor_id: String,
        refusal: PreparationRefusal,
    },
    Forget {
        executor_id: String,
        projects: Option<Vec<String>>,
    },
    Barrier(oneshot::Sender<Result<(), String>>),
}

#[derive(Default)]
pub struct PreparationRefusals {
    pub held: HashMap<String, HashMap<String, PreparationRefusal>>,
    touched: HashSet<(String, Option<String>)>,
    writer: Option<mpsc::UnboundedSender<PreparationWrite>>,
}

impl PreparationRefusals {
    fn attach(&mut self, writer: mpsc::UnboundedSender<PreparationWrite>) {
        self.writer = Some(writer);
        self.touched.clear();
    }

    #[cfg(test)]
    fn attach_stopped_writer_for_test(&mut self) {
        let (writer, writes) = mpsc::unbounded_channel();
        drop(writes);
        self.attach(writer);
    }

    pub fn refresh_environment(
        &mut self,
        executor_id: &str,
        identity: &str,
    ) -> (HashMap<String, PreparationRefusal>, Vec<String>) {
        let superseded: Vec<String> = self
            .held
            .get(executor_id)
            .map(|held| {
                held.values()
                    .filter(|refusal| refusal.environment_identity != identity)
                    .map(|refusal| refusal.project_id.clone())
                    .collect()
            })
            .unwrap_or_default();
        self.forget(executor_id, Some(superseded.clone()));
        (
            self.held.get(executor_id).cloned().unwrap_or_default(),
            superseded,
        )
    }

    pub fn record(&mut self, executor_id: &str, refusal: PreparationRefusal) {
        self.touched
            .insert((executor_id.to_string(), Some(refusal.project_id.clone())));
        self.held
            .entry(executor_id.to_string())
            .or_default()
            .insert(refusal.project_id.clone(), refusal.clone());
        self.send(PreparationWrite::Record {
            executor_id: executor_id.to_string(),
            refusal,
        });
    }

    pub fn forget(&mut self, executor_id: &str, projects: Option<Vec<String>>) {
        match &projects {
            None => {
                self.touched.insert((executor_id.to_string(), None));
                self.held.remove(executor_id);
            }
            Some(projects) if projects.is_empty() => return,
            Some(projects) => {
                for project_id in projects {
                    self.touched
                        .insert((executor_id.to_string(), Some(project_id.clone())));
                    if let Some(refusals) = self.held.get_mut(executor_id) {
                        refusals.remove(project_id);
                    }
                }
            }
        }
        self.send(PreparationWrite::Forget {
            executor_id: executor_id.to_string(),
            projects,
        });
    }

    pub fn barrier(&self) -> Result<Option<oneshot::Receiver<Result<(), String>>>, String> {
        let Some(writer) = &self.writer else {
            return Ok(None);
        };
        let (tx, rx) = oneshot::channel();
        writer
            .send(PreparationWrite::Barrier(tx))
            .map(|_| Some(rx))
            .map_err(|_| "the preparation refusal store's writer has stopped".to_string())
    }

    pub fn hydrate(&mut self, rows: Vec<(String, PreparationRefusal)>) {
        for (executor_id, refusal) in rows {
            let cleared = self.touched.contains(&(executor_id.clone(), None));
            let changed = self
                .touched
                .contains(&(executor_id.clone(), Some(refusal.project_id.clone())));
            if cleared || changed {
                continue;
            }
            self.held
                .entry(executor_id)
                .or_default()
                .entry(refusal.project_id.clone())
                .or_insert(refusal);
        }
    }

    fn send(&self, write: PreparationWrite) {
        if let Some(writer) = &self.writer {
            let _ = writer.send(write);
        }
    }
}

pub fn start_writer(
    refusals: &Mutex<PreparationRefusals>,
    db: Arc<LocalDb>,
    hydrate: impl FnOnce(Vec<(String, PreparationRefusal)>) + Send + 'static,
) {
    let (writer, writes) = mpsc::unbounded_channel();
    refusals.lock().unwrap().attach(writer);
    cairn_common::task::spawn_onto(
        tokio::runtime::Handle::try_current().ok().as_ref(),
        async move {
            match load_all(&db).await {
                Ok(rows) => hydrate(rows),
                Err(error) => log::warn!("{error}"),
            }
            apply_writes(&db, writes).await;
        },
        || {
            log::error!(
            "preparation refusal store could not start; refusals stay in memory, and a repair reports that it is not durable"
        )
        },
    );
}

async fn apply_writes(db: &LocalDb, mut writes: mpsc::UnboundedReceiver<PreparationWrite>) {
    let mut failed: Option<String> = None;
    while let Some(write) = writes.recv().await {
        let result = match write {
            PreparationWrite::Record {
                executor_id,
                refusal,
            } => record(db, &executor_id, &refusal).await,
            PreparationWrite::Forget {
                executor_id,
                projects,
            } => forget(db, &executor_id, projects.as_deref()).await,
            PreparationWrite::Barrier(done) => {
                let _ = done.send(failed.take().map_or(Ok(()), Err));
                Ok(())
            }
        };
        if let Err(error) = result {
            log::warn!("{error}");
            failed.get_or_insert(error);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparationRefusal {
    pub project_id: String,
    pub environment_identity: String,
    pub setup_identity: String,
    pub command: String,
    pub program: String,
    pub diagnostic: String,
    pub recorded_at_unix_ms: u64,
}

pub async fn load_all(db: &LocalDb) -> Result<Vec<(String, PreparationRefusal)>, String> {
    db.query_all(
        "SELECT executor_id, project_id, environment_identity, setup_identity, command, program,
                diagnostic, recorded_at
           FROM executor_preparation_refusals",
        (),
        |row| {
            Ok((
                row.text(0)?,
                PreparationRefusal {
                    project_id: row.text(1)?,
                    environment_identity: row.text(2)?,
                    setup_identity: row.text(3)?,
                    command: row.text(4)?,
                    program: row.text(5)?,
                    diagnostic: row.text(6)?,
                    recorded_at_unix_ms: u64::try_from(row.i64(7)?).unwrap_or_default(),
                },
            ))
        },
    )
    .await
    .map_err(|error| format!("load executor preparation refusals: {error}"))
}

pub async fn record(
    db: &LocalDb,
    executor_id: &str,
    refusal: &PreparationRefusal,
) -> Result<(), String> {
    db.execute(
        "INSERT INTO executor_preparation_refusals
              (executor_id, project_id, environment_identity, setup_identity, command, program,
               diagnostic, recorded_at)
              VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(executor_id, project_id) DO UPDATE SET
              environment_identity = excluded.environment_identity,
              setup_identity = excluded.setup_identity,
              command = excluded.command,
              program = excluded.program,
              diagnostic = excluded.diagnostic,
              recorded_at = excluded.recorded_at",
        (
            executor_id,
            refusal.project_id.as_str(),
            refusal.environment_identity.as_str(),
            refusal.setup_identity.as_str(),
            refusal.command.as_str(),
            refusal.program.as_str(),
            refusal.diagnostic.as_str(),
            i64::try_from(refusal.recorded_at_unix_ms).unwrap_or(i64::MAX),
        ),
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("record executor preparation refusal: {error}"))
}

async fn forget(
    db: &LocalDb,
    executor_id: &str,
    projects: Option<&[String]>,
) -> Result<(), String> {
    let result = match projects {
        None => {
            db.execute(
                "DELETE FROM executor_preparation_refusals WHERE executor_id = ?1",
                (executor_id,),
            )
            .await
        }
        Some(projects) => {
            for project_id in projects {
                db.execute(
                    "DELETE FROM executor_preparation_refusals
                      WHERE executor_id = ?1 AND project_id = ?2",
                    (executor_id, project_id.as_str()),
                )
                .await
                .map_err(|error| format!("forget executor preparation refusal: {error}"))?;
            }
            return Ok(());
        }
    };
    result
        .map(|_| ())
        .map_err(|error| format!("forget executor preparation refusals: {error}"))
}

pub fn runs_project_setup(repository: &RepositoryLocator) -> bool {
    matches!(
        repository,
        RepositoryLocator::ColocatedPath { .. } | RepositoryLocator::ManagedObjects { .. }
    )
}

pub fn refusal_applies(
    refusal: &PreparationRefusal,
    requirements: &ProjectPlacementRequirements,
) -> bool {
    !requirements.setup_identity.is_empty() && refusal.setup_identity == requirements.setup_identity
}

pub fn refused(refusal: &PreparationRefusal) -> PlacementRejectionReason {
    PlacementRejectionReason::PreparationRefused {
        project_id: refusal.project_id.clone(),
        command: refusal.command.clone(),
        program: refusal.program.clone(),
        recorded_at_unix_ms: refusal.recorded_at_unix_ms,
    }
}

pub fn is_preparation_rejection(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::PreparationToolchainMissing { .. }
            | PlacementRejectionReason::PreparationRefused { .. }
            | PlacementRejectionReason::BuildPrerequisitesMissing { .. }
    )
}

pub fn describe_preparation_rejections(rejected: &[PlacementRejection]) -> String {
    let rows: Vec<String> = rejected
        .iter()
        .filter(|rejection| is_preparation_rejection(&rejection.reason))
        .map(|rejection| {
            format!(
                "{}: {}",
                rejection.executor_name,
                rejection.reason.describe()
            )
        })
        .collect();
    if rows.is_empty() {
        String::new()
    } else {
        format!(" Cannot prepare this project: {}.", rows.join("; "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn captured_branch_placement_respects_repository_and_population() {
        use crate::eligibility::{structural_candidate_rejection, CandidateFacts, PlacementScope};
        use cairn_common::executor_protocol::{
            ExecutorCapabilities, ExecutorSelector, MachineRole, PeerProtocol,
        };

        let capabilities: ExecutorCapabilities = serde_json::from_value(serde_json::json!({
            "os": "linux",
            "arch": "x86_64",
            "logicalCores": 8,
            "toolchains": [],
            "projectsServed": ["p"],
        }))
        .unwrap();
        let reject = |request: &CellRequest| {
            structural_candidate_rejection(
                CandidateFacts {
                    executor_id: "remote",
                    advertised_at_unix_ms: 1,
                    capabilities: &capabilities,
                    isolation: None,
                    role: MachineRole::General,
                    publish_kinds: &[],
                    preparation_refusals: &Default::default(),
                    learned_repositories: &Default::default(),
                    colocated: false,
                    peer: PeerProtocol::CURRENT,
                },
                PlacementScope::of(request),
                1,
                || "remote".into(),
            )
        };

        let mut request =
            crate::queue::tests::request("branch", PlacementMobility::PinnedOrColocated);
        assert!(matches!(
            reject(&request),
            Some(PlacementRejectionReason::NotColocated)
        ));
        request.placement_mobility = PlacementMobility::SpillEligible;
        assert_eq!(reject(&request), None);

        request.executor = Some(ExecutorSelector {
            os: Some("linux".into()),
            ..ExecutorSelector::default()
        });
        assert_eq!(reject(&request), None);

        let mut ambient = request.clone();
        ambient.executor = None;
        ambient.placement_mobility = PlacementMobility::PinnedOrColocated;
        ambient.repository = RepositoryLocator::ExistingCheckout {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: "/repo".into(),
        };
        assert!(matches!(
            reject(&ambient),
            Some(PlacementRejectionReason::NotColocated)
        ));
        ambient.placement_mobility = PlacementMobility::SpillEligible;
        assert!(matches!(
            reject(&ambient),
            Some(PlacementRejectionReason::RepositoryNotTransferable { .. })
        ));

        let mut config = ExecutorConfig {
            project_id: "p".into(),
            project_key: "p".into(),
            default_timeout_seconds: 60,
            setup_commands: Vec::new(),
            populate: Default::default(),
            population_source_root: None,
        };
        config.populate.copy.push(".env".into());
        require_colocated_population(&mut request, &config).unwrap();
        assert_eq!(
            request.placement_mobility,
            PlacementMobility::PinnedOrColocated
        );
        assert!(matches!(
            reject(&request),
            Some(PlacementRejectionReason::PinMismatch { .. })
        ));
    }

    fn refusal(project_id: &str, identity: &str) -> PreparationRefusal {
        PreparationRefusal {
            project_id: project_id.into(),
            environment_identity: identity.into(),
            setup_identity: "setup".into(),
            command: "bun install --frozen-lockfile".into(),
            program: "bun".into(),
            diagnostic: "/bin/sh: 1: bun: not found".into(),
            recorded_at_unix_ms: 1_700_000_000_000,
        }
    }

    #[tokio::test]
    async fn refusals_round_trip_replace_and_forget_per_machine() {
        let db = cairn_core_base::storage::migrated_test_db("preparation-refusals.db").await;
        assert!(load_all(&db).await.unwrap().is_empty());

        record(&db, "bgsrv-ub2", &refusal("cairn", "a"))
            .await
            .unwrap();
        record(&db, "bgsrv-ub2", &refusal("cairn", "b"))
            .await
            .unwrap();
        record(&db, "bgsrv-ub2", &refusal("other", "b"))
            .await
            .unwrap();
        record(&db, "bbs", &refusal("cairn", "c")).await.unwrap();
        let mut rows = load_all(&db).await.unwrap();
        rows.sort_by(|a, b| (&a.0, &a.1.project_id).cmp(&(&b.0, &b.1.project_id)));
        assert_eq!(
            rows,
            vec![
                ("bbs".to_string(), refusal("cairn", "c")),
                ("bgsrv-ub2".to_string(), refusal("cairn", "b")),
                ("bgsrv-ub2".to_string(), refusal("other", "b")),
            ],
            "one row per (machine, project), the latest recording winning"
        );

        forget(&db, "bgsrv-ub2", Some(&["other".to_string()]))
            .await
            .unwrap();
        assert_eq!(load_all(&db).await.unwrap().len(), 2);
        forget(&db, "bgsrv-ub2", None).await.unwrap();
        let rows = load_all(&db).await.unwrap();
        assert_eq!(rows, vec![("bbs".to_string(), refusal("cairn", "c"))]);
    }
}

pub fn applicable_refusal<'e>(
    refusals: &'e HashMap<String, PreparationRefusal>,
    project_id: &str,
    repository: &RepositoryLocator,
    requirements: &ProjectPlacementRequirements,
) -> Option<&'e PreparationRefusal> {
    if !runs_project_setup(repository) {
        return None;
    }
    refusals
        .get(project_id)
        .filter(|refusal| refusal_applies(refusal, requirements))
}

use crate::{host::ResidencyHost, runtime::FleetRuntime};
use cairn_common::executor_protocol::{
    executor_names_match, CellOutcome, CellRequest, CellUnavailableReason, ExecutorConfig,
    PlacementMobility, ProcessBatch, ProjectCapability, LOCAL_EXECUTOR_NAME,
};
use cairn_common::toolchain_requirements::project_placement_requirements;
use cairn_config::fleet::{PlacementProfile, PlacementStance, COLOCATED_EXECUTOR_ID};
use std::path::{Path, PathBuf};

pub fn runs_in_live_checkout(repository: &RepositoryLocator) -> bool {
    matches!(repository, RepositoryLocator::ExistingCheckout { .. })
}

pub struct PreparedExecution {
    pub executor_config: ExecutorConfig,
    pub object_plane: Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    pub db: Arc<cairn_db::storage::LocalDb>,
    pub cell_client_env: Vec<(String, String)>,
    pub placement_policy: ActivePlacementPolicy,
    pub wait_horizon: Option<crate::placement_record::WaitHorizon>,
    pub source_store: Option<PathBuf>,
    pub batch_compile_closures: Vec<crate::check_declaration::CompileClosure>,
}

#[derive(Clone)]
pub struct ActivePlacementPolicy {
    pub name: String,
    pub profile: PlacementProfile,
}

impl ActivePlacementPolicy {
    pub fn evidence(
        &self,
        request: &CellRequest,
        changed_earliest_winner: bool,
    ) -> cairn_common::executor_protocol::PlacementPolicyEvidence {
        let stance = self.profile.stance(request.placement_work_class);
        cairn_common::executor_protocol::PlacementPolicyEvidence {
            profile_name: self.name.clone(),
            work_class: request.placement_work_class,
            stance: match stance {
                PlacementStance::LocalFirst => "localFirst",
                PlacementStance::RemoteFirst => "remoteFirst",
                PlacementStance::RemoteOnly => "remoteOnly",
                PlacementStance::Any => "any",
            }
            .to_string(),
            max_preference_delay_seconds: self.profile.max_preference_delay_seconds,
            changed_earliest_winner,
            constrained_by_mobility: !request.placement_mobility.may_spill()
                && !matches!(stance, PlacementStance::Any | PlacementStance::LocalFirst),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn default_profile() -> Self {
        Self {
            name: cairn_config::fleet::DEFAULT_PLACEMENT_PROFILE.to_string(),
            profile: cairn_config::fleet::built_in_profile(
                cairn_config::fleet::DEFAULT_PLACEMENT_PROFILE,
            )
            .unwrap()
            .clone(),
        }
    }
}

fn cell_build_service_env(
    host: &dyn ResidencyHost,
    repository: &RepositoryLocator,
) -> Vec<(String, String)> {
    if runs_in_live_checkout(repository) {
        return Vec::new();
    }
    host.build_service_client_env()
}

impl<H> FleetRuntime<H> {
    #[allow(clippy::result_large_err)]
    pub async fn prepare_request(
        &self,
        host: &dyn ResidencyHost,
        request: &mut CellRequest,
    ) -> Result<PreparedExecution, CellOutcome> {
        let config = host
            .dispatch_config()
            .map_err(|error| CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                diagnostic: format!("load cell settings: {error}"),
            })?;
        if matches!(request.repository, RepositoryLocator::ScratchOnly { .. }) {
            return Ok(PreparedExecution {
                wait_horizon: None,
                cell_client_env: Vec::new(),
                placement_policy: ActivePlacementPolicy {
                    name: config.active_placement_profile.clone(),
                    profile: config.active_placement_profile().clone(),
                },
                executor_config: ExecutorConfig {
                    project_id: request.project_id.clone(),
                    project_key: request.project_id.clone(),
                    default_timeout_seconds: config.default_timeout_seconds,
                    setup_commands: Vec::new(),
                    populate: Default::default(),
                    population_source_root: None,
                },
                object_plane: host.object_plane(),
                db: host.local_database(),
                source_store: None,
                batch_compile_closures: Vec::new(),
            });
        }
        let (local_repo_path, project_key) = host
            .project_checkout(&request.project_id)
            .await
            .map_err(|error| CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                diagnostic: format!("resolve cell project key: {error}"),
            })?;
        let project_path = local_repo_path.as_deref().or(match &request.repository {
            RepositoryLocator::ColocatedPath { absolute_path, .. }
            | RepositoryLocator::ExistingCheckout { absolute_path, .. } => {
                Some(absolute_path.as_str())
            }
            RepositoryLocator::ManagedObjects { .. } | RepositoryLocator::ScratchOnly { .. } => {
                None
            }
        });
        let project_path = project_path.ok_or_else(|| CellOutcome::Unavailable {
            reason: CellUnavailableReason::Preparation,
            diagnostic: "resolve canonical project setup: no local project checkout".into(),
        })?;
        let project_path = project_path.to_string();
        let project_path = project_path.as_str();
        let project_policy = if let Some(sealed) = &request.sealed_workspace_check {
            if sealed.project_id != request.project_id || sealed.sha.is_empty() {
                return Err(CellOutcome::Unavailable {
                    reason: CellUnavailableReason::Preparation,
                    diagnostic: "invalid sealed Workspace check configuration coordinates".into(),
                });
            }
            request
                .env
                .retain(|(key, _)| key != crate::check_declaration::CHECK_RUNNER_INPUTS_ENV);
            request.env.push((
                crate::check_declaration::CHECK_RUNNER_INPUTS_ENV.into(),
                sealed.runner_inputs.clone(),
            ));
            cairn_config::project_settings::ExecutionProjectPolicy {
                setup_commands: sealed.setup_commands.clone(),
                populate: sealed.populate.clone(),
                requires: sealed.requires.clone(),
            }
        } else {
            host.unsealed_project_policy(
                &request.project_id,
                request.placement_work_class.is_check_lane(),
            )
            .await
            .map_err(|diagnostic| CellOutcome::Unavailable {
                reason: CellUnavailableReason::Preparation,
                diagnostic,
            })?
        };
        *request.project_requirements = self.project_requirements_for(
            request,
            &project_policy.setup_commands,
            &project_policy.requires,
            project_path,
        );
        Ok(PreparedExecution {
            wait_horizon: None,
            cell_client_env: cell_build_service_env(host, &request.repository),
            placement_policy: ActivePlacementPolicy {
                name: config.active_placement_profile.clone(),
                profile: config.active_placement_profile().clone(),
            },
            executor_config: ExecutorConfig {
                project_id: request.project_id.clone(),
                project_key,
                default_timeout_seconds: config.default_timeout_seconds,
                setup_commands: project_policy.setup_commands,
                population_source_root: (!project_policy.populate.is_empty())
                    .then(|| project_path.to_string()),
                populate: project_policy.populate,
            },
            object_plane: host.object_plane(),
            db: host.local_database(),
            source_store: Some(host.object_source_store(Path::new(project_path))),
            batch_compile_closures: Vec::new(),
        })
    }

    // WHY: This keeps preparation temporaries out of the nested async poll frame.
    #[inline(never)]
    pub fn project_requirements_for(
        &self,
        request: &CellRequest,
        setup_commands: &[String],
        declared: &[ProjectCapability],
        project_path: &str,
    ) -> ProjectPlacementRequirements {
        let mut requirements = if runs_project_setup(&request.repository) {
            project_placement_requirements(setup_commands, declared, Path::new(project_path))
        } else {
            let declared = project_placement_requirements(&[], declared, Path::new(project_path));
            ProjectPlacementRequirements {
                prerequisite_scripts: declared.prerequisite_scripts,
                capabilities: declared.capabilities,
                ..ProjectPlacementRequirements::default()
            }
        };
        requirements.includes_learned = true;
        requirements
    }

    #[inline(never)]
    pub fn record_preparation(&self, request: &CellRequest, prepared: &PreparedExecution) {
        if matches!(request.repository, RepositoryLocator::ScratchOnly { .. }) {
            return;
        }
        self.record_project_requirements(request);
        self.note_colocated_population(
            &request.project_id,
            !prepared.executor_config.populate.is_empty(),
        );
    }

    #[allow(clippy::result_large_err)]
    pub async fn prepare_execution(
        &self,
        host: &dyn ResidencyHost,
        request: &mut CellRequest,
    ) -> Result<PreparedExecution, CellOutcome> {
        let prepared = self.prepare_request(host, request).await?;
        self.record_preparation(request, &prepared);
        if self.without_colocated_executor() && request.pinned_executor_id.is_none() {
            request.placement_mobility = PlacementMobility::SpillEligible;
        }
        Ok(prepared)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn stamp_project_requirements(
        &self,
        request: &mut CellRequest,
        setup_commands: &[String],
        declared: &[ProjectCapability],
        project_path: &str,
    ) {
        *request.project_requirements =
            self.project_requirements_for(request, setup_commands, declared, project_path);
        self.record_project_requirements(request);
    }

    fn record_project_requirements(&self, request: &CellRequest) {
        if runs_project_setup(&request.repository) {
            self.known_project_requirements.lock().unwrap().insert(
                request.project_id.clone(),
                (*request.project_requirements).clone(),
            );
            self.forget_superseded_setup_refusals(
                &request.project_id,
                &request.project_requirements.setup_identity,
            );
        }
    }

    pub fn forget_superseded_setup_refusals(&self, project_id: &str, setup_identity: &str) {
        let mut connections = self.connections.lock();
        let mut refusals = self.preparation_refusals.lock().unwrap();
        let stale: Vec<String> = refusals
            .held
            .iter()
            .filter(|(_, held)| {
                held.get(project_id)
                    .is_some_and(|refusal| refusal.setup_identity != setup_identity)
            })
            .map(|(executor_id, _)| executor_id.clone())
            .collect();
        for executor_id in stale {
            refusals.forget(&executor_id, Some(vec![project_id.to_string()]));
            if let Some(entry) = connections.get_mut(&executor_id) {
                entry.preparation_refusals.remove(project_id);
            }
        }
    }
}

// WHY: Operator login shells remove the routing variables but retain the restricted compiler wrapper.
pub fn takes_build_service_env(batch: &ProcessBatch) -> bool {
    !batch.items.iter().any(|item| {
        item.environment == cairn_common::executor_protocol::ProcessEnvironment::OperatorLoginShell
    })
}

pub fn with_cell_client_env(mut batch: ProcessBatch, env: &[(String, String)]) -> ProcessBatch {
    for item in &mut batch.items {
        for (key, value) in env {
            if !item.env.iter().any(|(existing, _)| existing == key) {
                item.env.push((key.clone(), value.clone()));
            }
        }
    }
    batch
}

pub fn require_colocated_population(
    request: &mut CellRequest,
    config: &ExecutorConfig,
) -> Result<(), String> {
    if config.populate.is_empty()
        || matches!(
            request.repository,
            RepositoryLocator::ExistingCheckout { .. } | RepositoryLocator::ScratchOnly { .. }
        )
    {
        return Ok(());
    }
    if request
        .executor
        .as_ref()
        .and_then(|selector| selector.name.as_deref())
        .is_some_and(|name| !executor_names_match(name, LOCAL_EXECUTOR_NAME))
    {
        return Err(
            "worktree population requires the local executor because ignored project content is available only in the runner's live primary checkout; remove the executor selector or run without worktree population"
                .into(),
        );
    }
    request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
    request.placement_mobility = PlacementMobility::PinnedOrColocated;
    Ok(())
}

impl PreparedExecution {
    pub fn plan(
        &self,
        request: &mut CellRequest,
        batch: Option<&ProcessBatch>,
    ) -> Result<crate::reservation_plan::ReservationPlan, String> {
        require_colocated_population(request, &self.executor_config)?;
        Ok(
            crate::reservation_plan::ReservationPlan::with_compile_closures(
                self.db.clone(),
                request,
                batch,
                &self.batch_compile_closures,
            ),
        )
    }
}

pub fn batch_sandbox_mode(
    reach: Option<cairn_domain::AgentReach>,
    repository: &RepositoryLocator,
) -> cairn_common::executor_protocol::ProcessSandboxMode {
    use cairn_common::executor_protocol::ProcessSandboxMode;
    match reach {
        Some(reach) if reach.is_sandboxed() => {
            if runs_in_live_checkout(repository) {
                ProcessSandboxMode::ReadOnlyCheckout
            } else {
                ProcessSandboxMode::Confined
            }
        }
        _ => ProcessSandboxMode::CredentialFloor,
    }
}

use crate::connection::{executor_public_name, ExecutorConnectionState};

pub fn environment_identity(entry: &ExecutorConnectionState, repair_epoch: i64) -> String {
    use sha2::Digest as _;
    let capabilities = &entry.advertisement.capabilities;
    let mut facts = vec![
        format!("device={}", entry.identity.device_id),
        format!("executor={}", entry.identity.executor_id),
        format!("repair={repair_epoch}"),
    ];
    match capabilities.toolchain_detection.as_ref() {
        Some(detection) => {
            facts.push(format!(
                "account={}|home={}",
                detection.account, detection.home
            ));
            let mut probes: Vec<String> = detection
                .probes
                .iter()
                .map(|probe| {
                    format!(
                        "probe={}|detected={}|path={}|detail={}",
                        probe.toolchain,
                        probe.detected,
                        probe.resolved_path.as_deref().unwrap_or(""),
                        probe.detail
                    )
                })
                .collect();
            probes.sort();
            facts.extend(probes);
        }
        None => facts.push("probes=unreported".to_string()),
    }
    match capabilities.build_prerequisites.as_ref() {
        Some(check) => facts.push(format!(
            "prerequisites={}|{:?}|{}",
            check.script, check.status, check.detail
        )),
        None => facts.push("prerequisites=unreported".to_string()),
    }
    match capabilities.sandbox.as_ref() {
        Some(evidence) => facts.push(format!(
            "sandbox={}|{}|{}|{}",
            evidence.cairn_sandboxed_marker,
            evidence.nested_sandbox_write_available,
            evidence.nested_sandbox_write_detail,
            evidence
                .nested_sandbox_write_context
                .as_ref()
                .map_or("no-context", |context| context
                    .fingerprint
                    .as_deref()
                    .unwrap_or("unfingerprinted"))
        )),
        None => facts.push("sandbox=unreported".to_string()),
    }
    if let Some(recovery) = capabilities
        .sandbox
        .as_ref()
        .and_then(|evidence| evidence.violation_recovery.as_ref())
    {
        facts.push(format!(
            "violation-recovery={:?}|{}",
            recovery.access,
            match recovery.outcome {
                cairn_common::executor_protocol::ViolationRecoveryOutcome::Measured { .. } =>
                    "measured",
                cairn_common::executor_protocol::ViolationRecoveryOutcome::Unmeasured {
                    ..
                } => "unmeasured",
            }
        ));
    }
    format!("{:x}", sha2::Sha256::digest(facts.join("\n").as_bytes()))
}

fn hydrate_preparation_refusals(
    connections: &crate::connection::ConnectionTable,
    refusals: &Mutex<PreparationRefusals>,
    rows: Vec<(String, PreparationRefusal)>,
) {
    let mut connections = connections
        .lock_uninstrumented()
        .unwrap_or_else(|poisoned| {
            connections.clear_poison();
            poisoned.into_inner()
        });
    let mut refusals = refusals.lock().unwrap();
    refusals.hydrate(rows);
    for entry in connections.values_mut() {
        stamp_preparation_refusals(&mut refusals, entry);
    }
}

pub fn stamp_preparation_refusals(
    refusals: &mut PreparationRefusals,
    entry: &mut ExecutorConnectionState,
) -> Vec<String> {
    let identity = preparation_environment_identity(entry);
    let (held, superseded) = refusals.refresh_environment(&entry.identity.executor_id, &identity);
    entry.preparation_refusals = held;
    superseded
}

pub fn preparation_environment_identity(entry: &ExecutorConnectionState) -> String {
    environment_identity(entry, 0)
}

impl<H> FleetRuntime<H> {
    pub fn record_preparation_refusal(
        &self,
        executor_id: &str,
        project_id: &str,
        setup_identity: &str,
        command: &str,
        program: &str,
        diagnostic: &str,
    ) -> bool {
        {
            // WHY: Stamp the live link under the connection lock before releasing the refusal book.
            let mut connections = self.connections.lock();
            let Some(entry) = connections.get_mut(executor_id) else {
                return false;
            };
            let mut refusals = self.preparation_refusals.lock().unwrap();
            refusals.record(
                executor_id,
                PreparationRefusal {
                    project_id: project_id.to_string(),
                    environment_identity: preparation_environment_identity(entry),
                    setup_identity: setup_identity.to_string(),
                    command: command.to_string(),
                    program: program.to_string(),
                    diagnostic: diagnostic.to_string(),
                    recorded_at_unix_ms: crate::unix_time_ms(),
                },
            );
            entry.preparation_refusals =
                refusals.held.get(executor_id).cloned().unwrap_or_default();
        }
        log::warn!(
            "executor {executor_id} cannot prepare cells for project {project_id}: `{program}` (run by `{command}`) is not on its PATH; excluded for that project until its evidence or the project's setup changes, or it is declared repaired"
        );
        true
    }

    pub fn note_preparation_refusal(
        &self,
        outcome: CellOutcome,
        executor_id: &str,
        project_id: &str,
        setup_identity: &str,
        runs_in_home: bool,
    ) -> CellOutcome {
        let CellOutcome::Unavailable {
            reason:
                reason @ CellUnavailableReason::PreparationCommandNotFound {
                    command,
                    program,
                    exit_code,
                },
            diagnostic,
        } = &outcome
        else {
            return outcome;
        };
        if setup_identity.is_empty()
            || !self.record_preparation_refusal(
                executor_id,
                project_id,
                setup_identity,
                command,
                program,
                diagnostic,
            )
        {
            return outcome;
        }
        let name = self
            .connections
            .lock()
            .get(executor_id)
            .map(executor_public_name)
            .unwrap_or_else(|| executor_id.to_string());
        let next = if runs_in_home {
            "; this job's environment there will be rebuilt on another machine on the next batch"
        } else {
            ""
        };
        CellOutcome::Unavailable {
            reason: reason.clone(),
            diagnostic: format!(
                "on {name}: cell preparation `{command}` failed because `{program}` is not on {name}'s PATH (exit {exit_code}). No commands ran. This is structural for {name} with project {project_id}, not for your branch or the fleet: {name} is now excluded from placement for {project_id} until it re-attaches with changed toolchains, the project's setup changes, or it is declared `repaired`{next}. Read cairn://executors/{name} for what it advertises.\n{diagnostic}"
            ),
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn attach_preparation_store(&self, db: Arc<cairn_core_base::storage::LocalDb>) {
        // WHY: The writer must not hold the fleet state that owns its sender.
        let connections = Arc::downgrade(&self.connections);
        let refusals = Arc::downgrade(&self.preparation_refusals);
        start_writer(&self.preparation_refusals, db, move |rows| {
            if let (Some(connections), Some(refusals)) = (connections.upgrade(), refusals.upgrade())
            {
                hydrate_preparation_refusals(&connections, &refusals, rows);
            }
        });
    }

    pub async fn clear_preparation_refusals(&self, executor_id: &str) -> Result<(), String> {
        let barrier = {
            let mut connections = self.connections.lock();
            let mut refusals = self.preparation_refusals.lock().unwrap();
            refusals.forget(executor_id, None);
            if let Some(entry) = connections.get_mut(executor_id) {
                entry.preparation_refusals.clear();
            }
            refusals.barrier()?
        };
        if let Some(barrier) = barrier {
            barrier.await.map_err(|_| {
                "the preparation refusal store stopped before the repair was written".to_string()
            })??;
        }
        Ok(())
    }
}

use crate::eligibility::{
    build_prerequisite_deficiency, github_credential_deficiency, setup_toolchain_deficiency,
};

pub const GITHUB_PROBE_REPOSITORY_LIMIT: usize = 16;

pub fn github_probe_repositories(entry: &ExecutorConnectionState) -> Vec<String> {
    let mut repositories: Vec<String> = Vec::new();
    for (project_id, learned) in entry.learned_repositories.iter() {
        if !crate::connection::serves_project(entry, project_id) {
            continue;
        }
        for repository in learned.iter().flatten() {
            if cairn_common::git_credential::url_host(repository).as_deref() == Some("github.com")
                && !repositories.contains(repository)
            {
                repositories.push(repository.clone());
            }
        }
    }
    if repositories.len() > GITHUB_PROBE_REPOSITORY_LIMIT {
        let omitted = repositories.split_off(GITHUB_PROBE_REPOSITORY_LIMIT);
        log::warn!(
            "executor {} probes {GITHUB_PROBE_REPOSITORY_LIMIT} GitHub repositories at most; its machine-wide credential state stands for {}",
            entry.identity.executor_id,
            omitted.join(", ")
        );
    }
    repositories
}

pub fn project_eligibility(
    entry: &ExecutorConnectionState,
    known: &HashMap<String, ProjectPlacementRequirements>,
) -> Vec<cairn_common::executor_protocol::ProjectEligibility> {
    let capabilities = &entry.advertisement.capabilities;
    let mut projects: Vec<&String> = known
        .keys()
        .chain(entry.preparation_refusals.keys())
        .collect();
    projects.sort();
    projects.dedup();
    projects
        .into_iter()
        .filter(|project_id| crate::connection::serves_project(entry, project_id))
        .map(|project_id| {
            let requirements = known.get(project_id).cloned().unwrap_or_default();
            let mut refusals: Vec<PlacementRejectionReason> =
                setup_toolchain_deficiency(capabilities, project_id, &requirements)
                    .into_iter()
                    .chain(github_credential_deficiency(
                        capabilities,
                        project_id,
                        &requirements,
                        &entry.learned_repositories,
                    ))
                    .collect();
            let mut unapplied_refusals = Vec::new();
            if let Some(refusal) = entry.preparation_refusals.get(project_id) {
                if refusal_applies(refusal, &requirements) {
                    refusals.push(refused(refusal));
                } else {
                    unapplied_refusals.push(refused(refusal));
                }
            }
            refusals.extend(build_prerequisite_deficiency(
                capabilities,
                project_id,
                &requirements,
                None,
                true,
            ));
            cairn_common::executor_protocol::ProjectEligibility {
                project_id: project_id.clone(),
                refusals,
                unapplied_refusals,
            }
        })
        .collect()
}

impl<H> FleetRuntime<H> {
    pub fn github_probe_repositories(&self, executor_id: &str) -> Vec<String> {
        self.connections
            .lock()
            .get(executor_id)
            .map(github_probe_repositories)
            .unwrap_or_default()
    }
}

use crate::check_declaration::CHECK_CADENCE_SANDBOX_MODE;
use cairn_common::executor_protocol::{
    GrantWidening, ProcessBatchExecution, ProcessBatchItem, ProcessSandboxMode, ResidencyFence,
    StatedAdmission, WorkloadEnvelope,
};

pub fn batch_runs_javascript(items: &[ProcessBatchItem]) -> bool {
    const RUNTIMES: [&str; 4] = ["bun", "bunx", "node", "npx"];
    items.iter().any(|item| match item.execution {
        ProcessBatchExecution::NativeShell => item.args.iter().any(|command| {
            command
                .split(|c: char| !c.is_alphanumeric())
                .any(|word| RUNTIMES.contains(&word))
        }),
        _ => std::iter::once(&item.program)
            .chain(&item.args)
            .any(|word| RUNTIMES.contains(&word.as_str())),
    })
}

pub struct NativeCommand {
    pub execution: ProcessBatchExecution,
    pub program: String,
    pub args: Vec<String>,
    pub stdin: Option<String>,
    pub timeout: Option<u32>,
    pub admission: Option<StatedAdmission>,
}

pub struct NativeBatch<'a, I> {
    pub commands: I,
    pub tool_use_id: &'a str,
    pub env: &'a [(String, String)],
    pub runner_context_id: String,
    pub sandbox_mode: ProcessSandboxMode,
    pub declared_checks: Option<&'a dyn crate::host::DeclaredCheckPolicy>,
    pub containment: Option<WorkloadEnvelope>,
    pub grant_widening: Option<GrantWidening>,
    pub sequential: bool,
    pub stop_on_error: bool,
    pub execution_residency: Option<ResidencyFence>,
}

pub fn native_process_batch(
    input: NativeBatch<'_, impl ExactSizeIterator<Item = Result<(String, NativeCommand), String>>>,
    sdk_packages: impl FnOnce() -> Result<
        Vec<cairn_common::wire_vocabulary::ResidentRuntimeAsset>,
        String,
    >,
) -> Result<ProcessBatch, String> {
    let NativeBatch {
        commands,
        tool_use_id,
        env,
        runner_context_id,
        sandbox_mode,
        declared_checks,
        containment,
        grant_widening,
        sequential,
        stop_on_error,
        execution_residency,
    } = input;
    let declared_check_mode = CHECK_CADENCE_SANDBOX_MODE;
    // WHY: A declared check can override confinement only when the envelope describes that policy.
    // Relay-only evidence speaks for every policy mode, so it is refused the override by name.
    let declared_checks = declared_checks.filter(|_| {
        containment.as_ref().is_none_or(|envelope| {
            !envelope.is_relay_only()
                && envelope
                    .matches_policy_mode(cairn_common::executor_protocol::PolicyMode::of(
                        declared_check_mode,
                    ))
                    .is_ok()
        })
    });
    let mut items = Vec::with_capacity(commands.len());
    for (index, command) in commands.enumerate() {
        let (
            header,
            NativeCommand {
                execution,
                program,
                args,
                stdin,
                timeout,
                admission: stated_admission,
            },
        ) = command?;
        let declared_check = execution == ProcessBatchExecution::NativeShell
            && matches!(args.as_slice(), [command] if declared_checks.is_some_and(|checks| checks.declares(command)));
        let item_sandbox_mode =
            (declared_check && sandbox_mode != declared_check_mode).then_some(declared_check_mode);
        if item_sandbox_mode.is_some() {
            log::info!("check-command exemption: running declared check {header:?} unfenced");
        }
        items.push(ProcessBatchItem {
            verdict_target: None,
            files: Vec::new(),
            stop_grace_ms: None,
            stated_admission,
            header,
            stream_id: cairn_common::run_contract::run_item_stream_id(tool_use_id, index),
            execution,
            program,
            args,
            env: env.to_vec(),
            stdin,
            timeout_ms: cairn_common::run_contract::clamp_run_item_timeout_ms(timeout).into(),
            silence_bound_ms: 0,
            command_resource_identity: None,
            verdict_environment_names: Vec::new(),
            sandbox_mode: item_sandbox_mode,
            environment: Default::default(),
        });
    }
    if let Some(envelope) = &containment {
        envelope
            .matches_policy_mode(cairn_common::executor_protocol::PolicyMode::of(
                sandbox_mode,
            ))
            .map_err(|mismatch| {
                format!("this batch's containment requirement cannot describe it: {mismatch}")
            })?;
    }
    let runtime_packages = if batch_runs_javascript(&items) {
        sdk_packages()
            .map_err(|error| format!("Cairn cannot provide @cairn/sdk to this batch: {error}"))?
    } else {
        Vec::new()
    };
    Ok(ProcessBatch {
        bucket_projection: None,
        grant_widening,
        preview: None,
        files: Vec::new(),
        runtime_packages,
        sequential,
        stop_on_error,
        sandbox_mode,
        containment,
        timeout_bases: Vec::new(),
        items,
        runner_context_id: Some(runner_context_id),
        execution_residency,
        node_scratch: None,
    })
}

type SerializeProcessBatch<'a> = Box<
    dyn FnOnce(
            &[(String, String)],
            String,
            cairn_common::executor_protocol::ProcessSandboxMode,
            Option<&dyn crate::host::DeclaredCheckPolicy>,
            Option<cairn_common::executor_protocol::WorkloadEnvelope>,
        ) -> Result<cairn_common::executor_protocol::ProcessBatch, String>
        + Send
        + 'a,
>;

type CompileClosures = for<'a> fn(
    cairn_core_base::jj::JjEnv,
    Option<&'a std::path::Path>,
    &'a str,
    &'a [cairn_common::executor_protocol::ProcessBatchItem],
    &'a cairn_domain::NarrowMemoryClass,
) -> futures_util::future::BoxFuture<
    'a,
    Vec<crate::check_declaration::CompileClosure>,
>;

pub struct ProcessBatchSubmission<'a> {
    pub wait_horizon: Option<crate::placement_record::WaitHorizon>,
    pub request: cairn_common::protocol::CallbackRequest,
    pub run_context: Option<cairn_core_base::run_context::RunContext>,
    pub tool_use_id: String,
    pub output_owners: Vec<Option<cairn_uri::OutputOwner>>,
    pub node_scratch: Option<cairn_common::executor_protocol::NodeScratchGrant>,
    pub serialize: SerializeProcessBatch<'a>,
    pub compile_closures: CompileClosures,
}

#[cfg(test)]
mod preparation_policy_tests {
    use super::*;
    use crate::testing::{choose_executor, fleet_entry, targeted_request};
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
    use std::collections::HashMap;

    #[test]
    fn population_policy_never_routes_runner_local_source_to_remote_executor() {
        let connections = HashMap::from([
            fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 1, &[]),
            fleet_entry("remote", "linux", 0, &[]),
        ]);
        let mut request = targeted_request("linux");
        request.executor.as_mut().unwrap().name = Some("remote".into());
        let mut config = ExecutorConfig {
            project_id: "p".into(),
            project_key: "p".into(),
            default_timeout_seconds: 5,
            setup_commands: Vec::new(),
            populate: Default::default(),
            population_source_root: Some("/runner/checkout".into()),
        };

        config.populate.copy = vec![".env".into()];

        assert!(require_colocated_population(&mut request, &config)
            .unwrap_err()
            .contains("local executor"));
        assert_eq!(
            choose_executor(&connections, &request)
                .unwrap()
                .unwrap()
                .executor_id,
            "remote"
        );
    }
}

#[cfg(test)]
mod batch_preparation_tests {
    use super::*;

    fn cache_batch_item(env: Vec<(String, String)>) -> ProcessBatchItem {
        ProcessBatchItem {
            verdict_target: None,
            files: Vec::new(),
            stop_grace_ms: None,
            stated_admission: None,
            header: "item".into(),
            stream_id: "stream:0".into(),
            execution: ProcessBatchExecution::NativeShell,
            program: String::new(),
            args: vec!["cargo build".into()],
            env,
            stdin: None,
            timeout_ms: 1_000,
            command_resource_identity: None,
            verdict_environment_names: Vec::new(),
            silence_bound_ms: 0,
            sandbox_mode: None,
            environment: Default::default(),
        }
    }

    #[test]
    fn every_item_of_a_cell_batch_is_pointed_at_the_compile_cache() {
        let injected = vec![("SCCACHE_SERVER_PORT".to_string(), "4227".to_string())];
        let batch = with_cell_client_env(
            ProcessBatch {
                bucket_projection: None,
                grant_widening: None,
                preview: None,
                files: Vec::new(),
                runtime_packages: Vec::new(),
                sequential: false,
                stop_on_error: true,
                sandbox_mode: ProcessSandboxMode::Unconfined,
                timeout_bases: Vec::new(),
                items: vec![
                    cache_batch_item(Vec::new()),
                    cache_batch_item(vec![(
                        "SCCACHE_SERVER_PORT".to_string(),
                        "4300".to_string(),
                    )]),
                ],
                runner_context_id: None,
                execution_residency: None,
                containment: None,
                node_scratch: None,
            },
            &injected,
        );

        assert_eq!(batch.items[0].env, injected);
        assert_eq!(
            batch.items[1].env,
            vec![("SCCACHE_SERVER_PORT".to_string(), "4300".to_string())]
        );
    }

    #[test]
    fn batch_confinement_follows_the_fence_dial_on_every_repository_shape() {
        use cairn_domain::Fence;
        let live = RepositoryLocator::ExistingCheckout {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: "/live".into(),
        };
        let cell = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: "/repo".into(),
        };

        for repository in [&live, &cell] {
            assert_eq!(
                crate::preparation::batch_sandbox_mode(Some(Fence::Allow.into()), repository),
                ProcessSandboxMode::CredentialFloor,
                "allow means no fence profile, on every repository shape, and \
                     never an agent batch that can read the operator credential"
            );
            assert_eq!(
                crate::preparation::batch_sandbox_mode(None, repository),
                ProcessSandboxMode::CredentialFloor,
                "a batch with no run identity has no fence, but it is still agent work"
            );
        }

        for fence in [Fence::Deny, Fence::Ask, Fence::Allow] {
            let relay_only = Some(cairn_domain::AgentReach::new(
                Some(fence),
                Some(cairn_domain::AgentNetwork::RelayOnly),
                None,
            ));
            assert_eq!(
                crate::preparation::batch_sandbox_mode(relay_only.clone(), &live),
                ProcessSandboxMode::ReadOnlyCheckout
            );
            assert_eq!(
                crate::preparation::batch_sandbox_mode(relay_only, &cell),
                ProcessSandboxMode::Confined
            );
        }
        assert_eq!(
            crate::preparation::batch_sandbox_mode(Some(Fence::Ask.into()), &live),
            ProcessSandboxMode::ReadOnlyCheckout
        );
        assert_eq!(
            crate::preparation::batch_sandbox_mode(Some(Fence::Deny.into()), &live),
            ProcessSandboxMode::ReadOnlyCheckout
        );
        assert_eq!(
            crate::preparation::batch_sandbox_mode(Some(Fence::Ask.into()), &cell),
            ProcessSandboxMode::Confined
        );
        assert_eq!(
            crate::preparation::batch_sandbox_mode(Some(Fence::Deny.into()), &cell),
            ProcessSandboxMode::Confined
        );
    }
}

#[cfg(test)]
mod checkout_preparation_tests {
    use super::*;
    use crate::connection::candidate_rejection;
    use crate::eligibility::PlacementScope;
    use crate::testing::{
        advertising, fleet_entry, live_checkout, project_needs, spillable_request,
        LINUX_PREREQUISITES, NOW, SETUP,
    };
    fn not_found(command: &str, program: &str) -> CellOutcome {
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::PreparationCommandNotFound {
                command: command.into(),
                program: program.into(),
                exit_code: 127,
            },
            diagnostic: format!(
                "cell preparation command failed: {command}\n/bin/sh: 1: {program}: not found"
            ),
        }
    }

    fn probed(entry: &mut ExecutorConnectionState, bun_detected: bool) {
        entry
            .advertisement
            .make_mut()
            .capabilities
            .toolchain_detection = Some(cairn_common::executor_protocol::ToolchainDetection {
            account: "dev".into(),
            home: "/home/dev".into(),
            probes: vec![cairn_common::executor_protocol::ToolchainProbe {
                toolchain: "bun".into(),
                command: "bun --version".into(),
                detected: bun_detected,
                resolved_path: bun_detected.then(|| "/home/dev/.bun/bin/bun".into()),
                detail: if bun_detected {
                    "1.2.3".into()
                } else {
                    "could not run: No such file or directory".into()
                },
                build_sha256: None,
                ..Default::default()
            }],
        });
        advertising(entry, if bun_detected { &["bun"] } else { &[] });
    }

    fn record_refusal(pool: &FleetRuntime<()>, id: &str) -> bool {
        pool.record_preparation_refusal(id, "p", SETUP, "bun install", "bun", "bun: not found")
    }

    async fn flush_preparation_store(pool: &FleetRuntime<()>) -> Result<(), String> {
        let barrier = pool.preparation_refusals.lock().unwrap().barrier()?;
        match barrier {
            Some(barrier) => barrier
                .await
                .map_err(|_| "the preparation refusal store's writer has stopped".to_string())?,
            None => Ok(()),
        }
    }

    #[test]
    fn the_executors_page_reports_project_eligibility_as_placement_decides_it() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (id, mut entry) = fleet_entry("bgsrv-ub2", "linux", 0, &[]);
        advertising(&mut entry, &[]);
        entry
            .advertisement
            .make_mut()
            .capabilities
            .projects_served
            .clear();
        pool.connections.lock().insert(id, entry);
        pool.known_project_requirements.lock().unwrap().extend([
            ("p".to_string(), project_needs(&["bun"], &[])),
            ("q".to_string(), project_needs(&[], &[])),
        ]);
        let inspection = pool.inspect_executors(NOW).remove(0);
        assert_eq!(inspection.project_eligibility.len(), 2);
        assert!(matches!(
            inspection.project_eligibility[0].refusals.as_slice(),
            [PlacementRejectionReason::PreparationToolchainMissing { .. }]
        ));
        assert!(inspection.project_eligibility[1].refusals.is_empty());
    }

    #[test]
    fn the_page_and_placement_judge_a_setup_refusal_through_the_same_cases() {
        let cases: [(&str, Option<&str>, bool, bool); 4] = [
            ("matching identity", Some(SETUP), true, true),
            ("different identity", Some("setup-changed"), true, false),
            ("unknown identity", None, true, false),
            ("no refusal", Some(SETUP), false, false),
        ];
        for (case, identity, recorded, applies) in cases {
            let pool = FleetRuntime::<()>::default().open_admission_for_test();
            let (id, mut entry) = fleet_entry("bgsrv-ub2", "linux", 0, &[]);
            entry
                .advertisement
                .make_mut()
                .capabilities
                .projects_served
                .clear();
            pool.connections.lock().insert(id.clone(), entry);
            if recorded {
                assert!(record_refusal(&pool, &id), "{case}");
            }
            let requirements = ProjectPlacementRequirements {
                setup_identity: identity.unwrap_or_default().into(),
                ..ProjectPlacementRequirements::default()
            };
            if identity.is_some() {
                pool.known_project_requirements
                    .lock()
                    .unwrap()
                    .insert("p".into(), requirements.clone());
            }

            let inspection = pool.inspect_executors(NOW).remove(0);
            let page = inspection
                .project_eligibility
                .iter()
                .find(|project| project.project_id == "p");
            let page_refuses = page.is_some_and(|project| {
                project.refusals.iter().any(|reason| {
                    matches!(reason, PlacementRejectionReason::PreparationRefused { .. })
                })
            });
            let mut request = spillable_request();
            request.executor = None;
            *request.project_requirements = requirements;
            let connections = pool.connections.lock().clone();
            let placement_refuses = matches!(
                candidate_rejection(&connections[&id], PlacementScope::of(&request), NOW),
                Some(PlacementRejectionReason::PreparationRefused { .. })
            );
            assert_eq!(
                (page_refuses, placement_refuses),
                (applies, applies),
                "{case}: (page, placement)"
            );
            let shown_unapplied = page.is_some_and(|project| {
                matches!(
                    project.unapplied_refusals.as_slice(),
                    [PlacementRejectionReason::PreparationRefused { .. }]
                )
            });
            assert_eq!(shown_unapplied, recorded && !applies, "{case}: unapplied");
        }
    }

    #[test]
    fn preparation_wire_shapes_round_trip_and_default() {
        let reason = CellUnavailableReason::PreparationCommandNotFound {
            command: "bun install".into(),
            program: "bun".into(),
            exit_code: 127,
        };
        let encoded = serde_json::to_string(&reason).unwrap();
        assert_eq!(
            serde_json::from_str::<CellUnavailableReason>(&encoded).unwrap(),
            reason
        );
        let request = spillable_request();
        let encoded = serde_json::to_value(&request).unwrap();
        assert!(encoded.get("projectRequirements").is_none());
        let decoded: CellRequest = serde_json::from_value(encoded).unwrap();
        assert!(decoded.project_requirements.is_empty());
        let mut needing = request;
        needing.project_requirements = project_needs(&["bun"], &[LINUX_PREREQUISITES]).into();
        let decoded: CellRequest =
            serde_json::from_value(serde_json::to_value(&needing).unwrap()).unwrap();
        assert_eq!(decoded.project_requirements, needing.project_requirements);
    }

    #[test]
    fn a_preparation_refusal_excludes_the_machine_for_its_project_and_setup_only() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (id, mut entry) = fleet_entry("bgsrv-ub2", "linux", 0, &[]);
        entry
            .advertisement
            .make_mut()
            .capabilities
            .projects_served
            .clear();
        pool.connections.lock().insert(id, entry);
        let outcome = pool.note_preparation_refusal(
            not_found("bun install --frozen-lockfile", "bun"),
            "bgsrv-ub2",
            "p",
            SETUP,
            true,
        );
        let CellOutcome::Unavailable { diagnostic, .. } = &outcome else {
            panic!("{outcome:?}");
        };
        assert!(diagnostic.starts_with("on bgsrv-ub2:"), "{diagnostic}");

        let connections = pool.connections.lock().clone();
        let entry = &connections["bgsrv-ub2"];
        let verdict =
            |request: &CellRequest| candidate_rejection(entry, PlacementScope::of(request), NOW);
        let mut for_p = spillable_request();
        for_p.executor = None;
        for_p.project_requirements = project_needs(&[], &[]).into();
        assert!(matches!(
            verdict(&for_p),
            Some(PlacementRejectionReason::PreparationRefused { ref program, .. }) if program == "bun"
        ));
        let mut for_q = for_p.clone();
        for_q.project_id = "q".into();
        assert_eq!(verdict(&for_q), None);
        let mut live = for_p.clone();
        live.repository = live_checkout();
        *live.project_requirements = Default::default();
        assert!(!verdict(&live).is_some_and(|reason| is_preparation_rejection(&reason)));
        let mut changed = for_p.clone();
        changed.project_requirements.setup_identity = "setup-changed".into();
        assert_eq!(verdict(&changed), None);

        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        pool.connections
            .lock()
            .extend([fleet_entry("bbs", "linux", 0, &[])]);
        pool.note_preparation_refusal(
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::Preparation,
                diagnostic: "lockfile had changes, but lockfile is frozen".into(),
            },
            "bbs",
            "p",
            SETUP,
            false,
        );
        assert!(pool.connections.lock()["bbs"]
            .preparation_refusals
            .is_empty());
    }

    #[tokio::test]
    async fn preparation_stamps_declared_capabilities_and_machines_hold_learned_repositories() {
        let project = tempfile::tempdir().unwrap();
        let path = project.path().to_str().unwrap();
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let mut managed = spillable_request();
        pool.stamp_project_requirements(&mut managed, &[], &[], path);
        assert!(managed.project_requirements.capabilities.is_empty());

        pool.stamp_project_requirements(
            &mut managed,
            &[],
            &[ProjectCapability::GithubCredential],
            path,
        );
        assert_eq!(
            managed.project_requirements.capabilities,
            [ProjectCapability::GithubCredential],
            "declared"
        );

        pool.learn_project_requirement(
            &managed.project_id.clone(),
            ProjectCapability::GithubCredential,
            Some("https://github.com/bleugreen/tm-cards".into()),
            "bginf-sp1",
            "96e4e69d",
        )
        .await;
        let mut live = spillable_request();
        live.repository = live_checkout();
        pool.stamp_project_requirements(&mut live, &[], &[], path);
        assert!(live.project_requirements.capabilities.is_empty());
        assert!(
            live.project_requirements.includes_learned,
            "a live checkout is held to what was learned"
        );
        for (id, served) in [("serves", live.project_id.as_str()), ("elsewhere", "other")] {
            let (id, mut entry) = fleet_entry(id, "linux", 0, &[]);
            entry.advertisement.make_mut().capabilities.projects_served = vec![served.into()];
            pool.connections.lock().insert(id, entry);
        }
        pool.stamp_learned_repositories();
        assert_eq!(
            pool.github_probe_repositories("serves"),
            ["https://github.com/bleugreen/tm-cards"],
            "the learned repository is what the probe checks"
        );
        assert!(
            pool.github_probe_repositories("elsewhere").is_empty(),
            "a machine that does not serve the project probes nothing for it"
        );
    }

    #[test]
    fn a_live_checkout_is_not_held_to_what_setup_needs() {
        let (_, mut bare) = fleet_entry("bgsrv-ub2", "linux", 0, &[]);
        advertising(&mut bare, &[]);
        let mut managed = spillable_request();
        managed.executor = None;
        managed.project_requirements = project_needs(&["bun"], &[]).into();
        assert!(matches!(
            candidate_rejection(&bare, PlacementScope::of(&managed), NOW),
            Some(PlacementRejectionReason::PreparationToolchainMissing { .. })
        ));
        let mut live = managed.clone();
        live.repository = live_checkout();
        *live.project_requirements = Default::default();
        assert!(!matches!(
            candidate_rejection(&bare, PlacementScope::of(&live), NOW),
            Some(
                PlacementRejectionReason::PreparationToolchainMissing { .. }
                    | PlacementRejectionReason::PreparationRefused { .. }
            )
        ));
        assert!(!runs_project_setup(&live_checkout()));
    }

    #[tokio::test]
    async fn a_refusal_lasts_until_the_machines_evidence_changes_or_it_is_repaired() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (id, mut entry) = fleet_entry("bgsrv-ub2", "linux", 0, &[]);
        probed(&mut entry, false);
        let reconnect = entry.clone();
        pool.connections.lock().insert(id.clone(), entry);
        assert!(record_refusal(&pool, &id));

        let mut same = reconnect.clone();
        assert!(stamp_preparation_refusals(
            &mut pool.preparation_refusals.lock().unwrap(),
            &mut same
        )
        .is_empty());
        assert!(same.preparation_refusals.contains_key("p"));

        let mut repaired_by_install = reconnect.clone();
        probed(&mut repaired_by_install, true);
        assert_eq!(
            stamp_preparation_refusals(
                &mut pool.preparation_refusals.lock().unwrap(),
                &mut repaired_by_install
            ),
            vec!["p".to_string()]
        );
        assert!(repaired_by_install.preparation_refusals.is_empty());
        assert!(pool.preparation_refusals.lock().unwrap().held[&id].is_empty());

        assert!(record_refusal(&pool, &id));
        pool.clear_preparation_refusals(&id).await.unwrap();
        assert!(pool.connections.lock()[&id].preparation_refusals.is_empty());
        let mut after_repair = reconnect;
        stamp_preparation_refusals(
            &mut pool.preparation_refusals.lock().unwrap(),
            &mut after_repair,
        );
        assert!(after_repair.preparation_refusals.is_empty());
    }

    #[tokio::test]
    async fn refusals_are_durable_across_a_runner_restart() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("fleet-preparation-refusals.db").await,
        );
        let (id, mut entry) = fleet_entry("bgsrv-ub2", "linux", 0, &[]);
        probed(&mut entry, false);
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        pool.connections.lock().insert(id.clone(), entry.clone());
        pool.attach_preparation_store(db.clone());
        assert!(record_refusal(&pool, &id));
        flush_preparation_store(&pool).await.unwrap();

        let restarted = FleetRuntime::<()>::default().open_admission_for_test();
        restarted.connections.lock().insert(id.clone(), entry);
        restarted.attach_preparation_store(db);
        flush_preparation_store(&restarted).await.unwrap();
        let refusal = &restarted.connections.lock()[&id].preparation_refusals["p"];
        assert_eq!(
            (refusal.program.as_str(), refusal.setup_identity.as_str()),
            ("bun", SETUP)
        );
    }

    #[test]
    fn a_changed_setup_forgets_the_refusals_recorded_under_the_old_one() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        pool.connections.lock().extend([
            fleet_entry("bgsrv-ub2", "linux", 0, &[]),
            fleet_entry("bbs", "linux", 0, &[]),
        ]);
        for id in ["bgsrv-ub2", "bbs"] {
            assert!(record_refusal(&pool, id));
        }
        pool.forget_superseded_setup_refusals("p", SETUP);
        assert_eq!(
            pool.preparation_refusals.lock().unwrap().held["bbs"].len(),
            1
        );

        pool.forget_superseded_setup_refusals("p", "setup-changed");
        for id in ["bgsrv-ub2", "bbs"] {
            assert!(pool.preparation_refusals.lock().unwrap().held[id].is_empty());
            assert!(pool.connections.lock()[id].preparation_refusals.is_empty());
        }
    }

    #[tokio::test]
    async fn a_repair_is_never_overtaken_by_an_older_recording_or_by_hydration() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("preparation-ordering.db").await);
        let (id, mut entry) = fleet_entry("bgsrv-ub2", "linux", 0, &[]);
        probed(&mut entry, false);

        // WHY: no await separates record and repair, so the recording's write
        // is still queued.
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        pool.connections.lock().insert(id.clone(), entry.clone());
        pool.attach_preparation_store(db.clone());
        assert!(record_refusal(&pool, &id));
        pool.clear_preparation_refusals(&id).await.unwrap();
        assert!(load_all(&db).await.unwrap().is_empty());

        let restarted = FleetRuntime::<()>::default().open_admission_for_test();
        restarted
            .connections
            .lock()
            .insert(id.clone(), entry.clone());
        restarted.attach_preparation_store(db.clone());
        flush_preparation_store(&restarted).await.unwrap();
        assert!(restarted.connections.lock()[&id]
            .preparation_refusals
            .is_empty());

        record(
            &db,
            &id,
            &PreparationRefusal {
                project_id: "p".into(),
                environment_identity: preparation_environment_identity(&entry),
                setup_identity: SETUP.into(),
                command: "bun install".into(),
                program: "bun".into(),
                diagnostic: "bun: not found".into(),
                recorded_at_unix_ms: NOW,
            },
        )
        .await
        .unwrap();
        let racing = FleetRuntime::<()>::default().open_admission_for_test();
        racing.connections.lock().insert(id.clone(), entry);
        racing.attach_preparation_store(db.clone());
        racing.clear_preparation_refusals(&id).await.unwrap();
        assert!(racing
            .preparation_refusals
            .lock()
            .unwrap()
            .held
            .get(&id)
            .is_none_or(HashMap::is_empty));
        assert!(racing.connections.lock()[&id]
            .preparation_refusals
            .is_empty());
        assert!(load_all(&db).await.unwrap().is_empty());
    }

    #[test]
    fn a_recording_racing_a_repair_never_leaves_a_stale_connection_copy() {
        for _ in 0..200 {
            let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
            pool.connections
                .lock()
                .extend([fleet_entry("bgsrv-ub2", "linux", 0, &[])]);
            let start = Arc::new(std::sync::Barrier::new(2));
            let recorder = {
                let (pool, start) = (pool.clone(), start.clone());
                std::thread::spawn(move || {
                    start.wait();
                    record_refusal(&pool, "bgsrv-ub2");
                })
            };
            let repairer = {
                let (pool, start) = (pool.clone(), start.clone());
                std::thread::spawn(move || {
                    start.wait();
                    tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap()
                        .block_on(pool.clear_preparation_refusals("bgsrv-ub2"))
                        .unwrap();
                })
            };
            recorder.join().unwrap();
            repairer.join().unwrap();
            let held = pool
                .preparation_refusals
                .lock()
                .unwrap()
                .held
                .get("bgsrv-ub2")
                .cloned()
                .unwrap_or_default();
            assert_eq!(
                pool.connections.lock()["bgsrv-ub2"].preparation_refusals,
                held
            );
        }
    }

    #[tokio::test]
    async fn a_repair_that_is_not_durable_fails() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("preparation-repair-failure.db").await,
        );
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        pool.connections
            .lock()
            .extend([fleet_entry("bgsrv-ub2", "linux", 0, &[])]);
        pool.attach_preparation_store(db.clone());
        flush_preparation_store(&pool).await.unwrap();
        db.execute_batch("DROP TABLE executor_preparation_refusals")
            .await
            .unwrap();
        assert!(record_refusal(&pool, "bgsrv-ub2"));
        pool.clear_preparation_refusals("bgsrv-ub2")
            .await
            .unwrap_err();

        let stopped = FleetRuntime::<()>::default().open_admission_for_test();
        stopped
            .connections
            .lock()
            .extend([fleet_entry("bgsrv-ub2", "linux", 0, &[])]);
        stopped
            .preparation_refusals
            .lock()
            .unwrap()
            .attach_stopped_writer_for_test();
        stopped
            .clear_preparation_refusals("bgsrv-ub2")
            .await
            .unwrap_err();
    }
}
