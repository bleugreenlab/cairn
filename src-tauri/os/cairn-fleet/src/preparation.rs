//! Machines that could not prepare a project's cells.
//!
//! Every cell for a project runs the project's setup commands before its first
//! command, so a host toolchain the setup runs that the machine does not have
//! fails every batch of that project placed there, whatever the batch was. The
//! executor reports it only on host evidence (a bare-named toolchain its own
//! PATH cannot resolve); a missing branch-owned script never lands here. The
//! placement gate that predicts this from advertised toolchains
//! (`setup_toolchain_deficiency` in the fleet) only sees programs the fleet
//! has a toolchain for; this is the after-the-fact half, for everything else.
//!
//! A refusal is scoped to (executor, project) — the machine stays eligible
//! for every other project — to the project's setup identity (a changed setup
//! is not refused on it), and to the machine's probe-derived environment
//! identity: a re-attach advertising different evidence drops it, identical
//! evidence keeps it (a reconnect is not a repair), and an operator's
//! `repaired` clears the machine's refusals outright.
//!
//! Durable writes go through one ordered writer (see `FleetRuntime::attach_preparation_store`)
//! so a repair can never be overtaken by an earlier recording, and startup
//! hydration never restores a row memory has since recorded or forgotten.

use cairn_common::executor_protocol::{
    PlacementRejection, PlacementRejectionReason, ProjectPlacementRequirements, RepositoryLocator,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

/// One durable change, applied by the writer in the order it was made.
enum PreparationWrite {
    Record {
        executor_id: String,
        refusal: PreparationRefusal,
    },
    Forget {
        executor_id: String,
        projects: Option<Vec<String>>,
    },
    /// Answered once every write enqueued before it has been applied: `Err`
    /// names the first write since the previous barrier that failed, so a
    /// caller never reads a failed write as durable.
    Barrier(oneshot::Sender<Result<(), String>>),
}

/// The runner's refusals, the record of what changed them since the store
/// was read, and the ordered writer that persists them — under one lock, so
/// the order memory changes in is the order the store is written in.
#[derive(Default)]
pub struct PreparationRefusals {
    /// By executor id, then project id.
    pub held: HashMap<String, HashMap<String, PreparationRefusal>>,
    /// `(executor, Some(project))` recorded or forgotten, or `(executor, None)`
    /// cleared outright, since the store attached. Hydration never restores a
    /// row for any of these: memory has a newer answer than the store's.
    touched: HashSet<(String, Option<String>)>,
    writer: Option<mpsc::UnboundedSender<PreparationWrite>>,
}

impl PreparationRefusals {
    fn attach(&mut self, writer: mpsc::UnboundedSender<PreparationWrite>) {
        self.writer = Some(writer);
        self.touched.clear();
    }

    #[cfg(feature = "test-utils")]
    pub fn attach_stopped_writer_for_test(&mut self) {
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

    /// Forget a machine's refusals: all of them, or only the named projects.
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

    /// A receiver answered once everything enqueued so far has been applied,
    /// `Ok(None)` when there is no store, and `Err` when the store's writer
    /// has stopped — which is not the same as having no store.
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

    /// Adopt the store's rows, except where memory has moved on since.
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

/// Apply writes in order until the fleet drops its sender.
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

/// One machine's recorded failure to prepare one project.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparationRefusal {
    pub project_id: String,
    /// The machine's environment identity when this was recorded.
    pub environment_identity: String,
    /// The project's setup identity it failed under.
    pub setup_identity: String,
    /// The setup command that failed.
    pub command: String,
    /// The host program it could not find.
    pub program: String,
    /// The preparation diagnostic as the machine reported it.
    pub diagnostic: String,
    pub recorded_at_unix_ms: u64,
}

/// Every recorded refusal, by executor id.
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

/// Record (or replace) one machine's refusal for one project.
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

/// Forget one machine's refusals: all of them, or only the named projects.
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

/// Whether a cell over this repository runs the project's setup commands. An
/// existing checkout is a live tree the executor never prepares, and scratch
/// work has no project; neither is held to what preparation needs.
pub fn runs_project_setup(repository: &RepositoryLocator) -> bool {
    matches!(
        repository,
        RepositoryLocator::ColocatedPath { .. } | RepositoryLocator::ManagedObjects { .. }
    )
}

/// Whether a machine's recorded preparation refusal applies to work running
/// the setup `requirements` were derived from: the one definition placement
/// and the executors page both read. A refusal speaks only for the setup it
/// was recorded under, so one this runner cannot match does not exclude the
/// machine, whether the setup changed or this runner has not resolved the
/// project's setup since it started (an empty identity). Placement proceeds
/// there, and a fault still present refuses again and is recorded under the
/// identity then known; an unmatched refusal that excluded would need an
/// operator's `repaired` to lift.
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

/// Whether a rejection is about the machine being unable to prepare or build
/// the project's work: structural for that machine and project, and not
/// relieved by waiting.
pub fn is_preparation_rejection(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::PreparationToolchainMissing { .. }
            | PlacementRejectionReason::PreparationRefused { .. }
            | PlacementRejectionReason::BuildPrerequisitesMissing { .. }
    )
}

/// The machines that cannot prepare this project, as one trailing sentence,
/// or nothing. Leads with a space so a caller can splice it in.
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

/// The machine's recorded refusal for this project, if it applies to work
/// over `repository` running the setup `requirements` were derived from.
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
use cairn_config::fleet::{PlacementProfile, COLOCATED_EXECUTOR_ID};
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
    pub source_store: Option<PathBuf>,
    pub batch_compile_closures: Vec<crate::check_declaration::CompileClosure>,
}

#[derive(Clone)]
pub struct ActivePlacementPolicy {
    pub name: String,
    pub profile: PlacementProfile,
}

impl ActivePlacementPolicy {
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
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
        let mut capabilities = declared.to_vec();
        capabilities.extend(self.learned_requirements.capabilities(&request.project_id));
        if runs_project_setup(&request.repository) {
            project_placement_requirements(setup_commands, &capabilities, Path::new(project_path))
        } else {
            let declared =
                project_placement_requirements(&[], &capabilities, Path::new(project_path));
            ProjectPlacementRequirements {
                prerequisite_scripts: declared.prerequisite_scripts,
                capabilities: declared.capabilities,
                ..ProjectPlacementRequirements::default()
            }
        }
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
    fence: Option<cairn_domain::Fence>,
    repository: &RepositoryLocator,
) -> cairn_common::executor_protocol::ProcessSandboxMode {
    use cairn_common::executor_protocol::ProcessSandboxMode;
    match fence {
        Some(fence) if cairn_core_base::services::sandbox::sandbox_applies(fence) => {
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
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

pub const GITHUB_PROBE_REPOSITORY_LIMIT: usize = 4;

pub fn github_probe_repositories(
    learned: &[crate::learned_requirements::LearnedRequirement],
    projects_served: &[String],
) -> Vec<String> {
    let mut repositories: Vec<String> = Vec::new();
    for requirement in learned {
        let Some(repository) = requirement.evidence_repository.as_ref() else {
            continue;
        };
        if requirement.capability == ProjectCapability::GithubCredential
            && crate::eligibility::projects_serve(projects_served, &requirement.project_id)
            && cairn_common::git_credential::url_host(repository).as_deref() == Some("github.com")
            && !repositories.contains(repository)
        {
            repositories.push(repository.clone());
        }
    }
    repositories.truncate(GITHUB_PROBE_REPOSITORY_LIMIT);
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
    pub fn github_probe_repositories(&self, executor_id: &str) -> Vec<String> {
        let served = self
            .connections
            .lock()
            .get(executor_id)
            .filter(|entry| !entry.colocated)
            .map(|entry| entry.advertisement.capabilities.projects_served.clone())
            .unwrap_or_default();
        github_probe_repositories(&self.learned_requirements.all(), &served)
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
    let declared_checks = declared_checks.filter(|_| {
        containment.as_ref().is_none_or(|envelope| {
            envelope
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
