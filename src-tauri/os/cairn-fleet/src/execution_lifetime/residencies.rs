use super::{residency_core_failure, PendingMaterializationRead, PreparedResidencyDispatch};
use crate::connection::{
    executor_public_name, link_silence_ms, memory_brake_exists, process_fit, selected_executor,
    SelectedExecutor,
};
use crate::host::ResidencyHost;
use crate::placement_facts::ProcessFit;
use crate::placement_record::executor_unavailable;
use crate::runtime::FleetRuntime;
use crate::{queue, resource_profiles, unix_time_ms};
use cairn_common::executor_protocol::{
    CellOutcome, ExecutorMessage, MaterializationReadFailureKind, MaterializationReadRequest,
    MaterializationReadResult, PlacementRejectionReason, ResidencyFailureKind, ResidencyFence,
    ResidencyHolder, ResidencyResult, ResidencyRuntimeConfig,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

pub const RESIDENCY_RESPONSE_FLOOR_MS: u64 = 30_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaterializationReadCandidate {
    pub executor_id: String,
    pub generation: u64,
    pub cell_id: String,
    pub materialization_generation: Option<String>,
    pub fence: ResidencyFence,
}
pub enum ResidencyGrantAnswer {
    Answered(Box<ResidencyResult>),
    Requeued,
    Gone(Box<CellOutcome>),
    LinkSilent,
    Rebound { generation: u64 },
}

impl<H> FleetRuntime<H> {
    pub fn select_materialization_read_candidate(
        &self,
        run_id: &str,
        job_id: &str,
        project_id: &str,
        repository: &cairn_common::executor_protocol::RepositoryIdentity,
        base_commit: &str,
    ) -> Result<MaterializationReadCandidate, MaterializationReadFailureKind> {
        let connections = self.connections.lock();
        let mut candidates = Vec::new();
        for (executor_id, connection) in connections.iter() {
            for cell in &connection.snapshot.cells {
                if cell.project_id != project_id
                    || cell.lifecycle
                        != cairn_common::executor_protocol::PersistentCellLifecycle::Active
                {
                    continue;
                }
                let Some(residency) = cell.residency.as_ref() else {
                    continue;
                };
                if residency.phase != cairn_common::executor_protocol::ResidencyPhase::Active
                    || residency.current_base_commit != base_commit
                    || residency.repository.identity() != *repository
                {
                    continue;
                }
                let holder_rank = match residency.holder {
                    ResidencyHolder::Job { .. } => 0u8,
                    ResidencyHolder::ProjectTerminals { .. } => 1,
                    ResidencyHolder::Workflow { .. } => 2,
                    ResidencyHolder::DevInstance { .. } => 3,
                    ResidencyHolder::BranchPreview { .. } => 4,
                    ResidencyHolder::Service { .. } => 5,
                };
                let owner_ref_matches = residency.owner_ref.as_ref().is_some_and(|owner| {
                    owner.project_id == project_id && owner.job_id.as_deref() == Some(job_id)
                });
                let holder_id = match &residency.holder {
                    ResidencyHolder::Job { job_id } => job_id.clone(),
                    ResidencyHolder::DevInstance { instance_id } => instance_id.clone(),
                    ResidencyHolder::ProjectTerminals { project_id } => project_id.clone(),
                    ResidencyHolder::Workflow { run_id } => run_id.clone(),
                    ResidencyHolder::Service { service_id } => service_id.clone(),
                    ResidencyHolder::BranchPreview { preview_id } => preview_id.clone(),
                };
                let holder_id_matches =
                    residency.owner_ref.is_none() && (holder_id == job_id || holder_id == run_id);
                if !owner_ref_matches && !holder_id_matches {
                    continue;
                }
                let specificity = if owner_ref_matches { 0u8 } else { 1u8 };
                candidates.push((
                    (
                        specificity,
                        holder_rank,
                        holder_id,
                        residency.holder.storage_key(),
                        executor_id,
                        &cell.cell_id,
                        &residency.incarnation_id,
                        cell.cell_epoch,
                        &cell.preparation_fingerprint,
                    ),
                    connection.generation,
                    &residency.holder,
                ));
            }
        }
        candidates.sort_by(|left, right| left.0.cmp(&right.0));
        let Some((selected, generation, holder)) = candidates.first() else {
            return Err(MaterializationReadFailureKind::NoActiveMaterializationLease);
        };
        if candidates
            .get(1)
            .is_some_and(|(next, _, _)| next == selected)
        {
            return Err(MaterializationReadFailureKind::MaterializationUnavailable);
        }
        let (_, _, _, _, executor_id, cell_id, incarnation_id, cell_epoch, fingerprint) = selected;
        Ok(MaterializationReadCandidate {
            executor_id: executor_id.to_string(),
            generation: *generation,
            cell_id: cell_id.to_string(),
            materialization_generation: Option::clone(fingerprint),
            fence: ResidencyFence {
                holder: ResidencyHolder::clone(holder),
                incarnation_id: incarnation_id.to_string(),
                cell_epoch: *cell_epoch,
            },
        })
    }

    pub async fn read_resident_materialization(
        &self,
        executor_id: &str,
        generation: u64,
        request: MaterializationReadRequest,
    ) -> MaterializationReadResult {
        let fail = |kind, diagnostic: &str| MaterializationReadResult::Failed {
            kind,
            diagnostic: diagnostic.to_string(),
        };
        let sender = {
            let connections = self.connections.lock();
            let Some(connection) = connections
                .get(executor_id)
                .filter(|connection| connection.generation == generation)
            else {
                return fail(
                    MaterializationReadFailureKind::MaterializationUnavailable,
                    "selected executor generation is unavailable",
                );
            };
            connection.sender.clone()
        };
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        self.pending_materialization_reads.lock().unwrap().insert(
            correlation_id.clone(),
            PendingMaterializationRead {
                executor_id: executor_id.to_string(),
                generation,
                waiter: tx,
            },
        );
        if sender
            .send(ExecutorMessage::MaterializationReadRequest {
                correlation_id: correlation_id.clone(),
                request: request.clone(),
            })
            .is_err()
        {
            self.pending_materialization_reads
                .lock()
                .unwrap()
                .remove(&correlation_id);
            return fail(
                MaterializationReadFailureKind::MaterializationUnavailable,
                "executor connection closed during materialization read dispatch",
            );
        }
        let timeout = Duration::from_millis(
            request
                .deadline_unix_ms
                .saturating_sub(unix_time_ms())
                .max(1),
        );
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => fail(
                MaterializationReadFailureKind::MaterializationUnavailable,
                "executor dropped the materialization read response",
            ),
            Err(_) => {
                self.pending_materialization_reads
                    .lock()
                    .unwrap()
                    .remove(&correlation_id);
                fail(
                    MaterializationReadFailureKind::DeadlineExceeded,
                    "materialization read response deadline elapsed",
                )
            }
        }
    }

    pub async fn await_residency_grant(
        &self,
        entry_id: &str,
        response: &mut oneshot::Receiver<ResidencyResult>,
        entry_rx: &mut oneshot::Receiver<CellOutcome>,
        dispatched_generation: u64,
    ) -> ResidencyGrantAnswer {
        let mut deadline = Instant::now() + Duration::from_millis(RESIDENCY_RESPONSE_FLOOR_MS);
        let mut observed = Instant::now();
        loop {
            let Some(wake) = self.queue.wake_of(entry_id) else {
                return ResidencyGrantAnswer::Gone(Box::new(
                    entry_rx
                        .await
                        .unwrap_or_else(|_| executor_unavailable("acquisition cancelled".into())),
                ));
            };
            let notified = wake.notified();
            let connection_ready = self.connection_ready.notified();
            let binding = match self.queue.state_of(entry_id) {
                Some(queue::EntryState::Queued) => return ResidencyGrantAnswer::Requeued,
                Some(queue::EntryState::Claimed {
                    executor_id,
                    generation,
                    ..
                }) => (executor_id, generation),
                _ => {
                    return ResidencyGrantAnswer::Gone(Box::new(entry_rx.await.unwrap_or_else(
                        |_| executor_unavailable("acquisition cancelled".into()),
                    )));
                }
            };
            if binding.1 != dispatched_generation {
                return ResidencyGrantAnswer::Rebound {
                    generation: binding.1,
                };
            }
            let now = Instant::now();
            if self.residency_link_is_fresh(&binding.0, binding.1) {
                deadline += now.saturating_duration_since(observed);
            }
            observed = now;
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                return ResidencyGrantAnswer::LinkSilent;
            }
            tokio::select! {
                result = &mut *response => {
                    // WHY: A requeued entry supersedes a result arriving from the revoked binding.
                    match self.queue.state_of(entry_id) {
                        Some(queue::EntryState::Queued) => return ResidencyGrantAnswer::Requeued,
                        Some(queue::EntryState::Claimed { .. }) => return ResidencyGrantAnswer::Answered(Box::new(result.unwrap_or_else(|_|
                            residency_core_failure(ResidencyFailureKind::Admission, "executor dropped the residency acquisition response", None)))),
                        _ => return ResidencyGrantAnswer::Gone(Box::new(entry_rx.await.unwrap_or_else(|_| executor_unavailable("acquisition cancelled".into())))),
                    }
                },
                outcome = &mut *entry_rx => return ResidencyGrantAnswer::Gone(Box::new(outcome.unwrap_or_else(|_| executor_unavailable("acquisition cancelled".into())))),
                _ = notified => {},
                _ = connection_ready => {},
                _ = tokio::time::sleep(remaining.min(Duration::from_millis(250))) => {},
            }
        }
    }

    pub async fn resident_command_misfit(
        &self,
        db: Arc<cairn_db::storage::LocalDb>,
        selected: &SelectedExecutor,
        project_id: &str,
        launch_command: Option<&str>,
    ) -> Option<String> {
        let context = selected.profile_context();
        self.learn_resident_kills(db.clone(), &selected.executor_id, &context)
            .await;
        let command = launch_command?;
        let class = cairn_common::executor_protocol::CellCommandClass::classify(command);
        let identity = resource_profiles::ad_hoc_identity(project_id, command, class);
        let suite = resource_profiles::suite_key(project_id, identity.as_ref(), class)?;
        let evidence = resource_profiles::resolve_process_demand(
            db,
            identity.as_ref(),
            Some(&suite),
            class,
            None,
            &context,
        )
        .await;
        let connections = self.connections.lock();
        let entry = connections.get(&selected.executor_id)?;
        // WHY: A terminal cannot move like a batch, so a measured misfit for its own suite is final.
        let own_suite = suite.split_once('/').map(|(_, name)| name);
        let reason = match process_fit(&evidence, entry)? {
            ProcessFit::Refused(reason) => reason,
            ProcessFit::Deferred(misfit) if misfit.suite.as_deref() == own_suite => {
                PlacementRejectionReason::ProcessTooLarge(misfit)
            }
            _ => return None,
        };
        Some(format!(
            "{} cannot run this terminal's command: {}. Nothing was started; run the command as a batch, which placement sends to a machine that can hold it and whose measurement then judges this command in a terminal, or start the terminal on such a machine.",
            executor_public_name(entry),
            reason.describe()
        ))
    }

    pub async fn learn_resident_kills(
        &self,
        db: Arc<cairn_db::storage::LocalDb>,
        executor_id: &str,
        context: &resource_profiles::ProfileContext,
    ) {
        let (kills, memory_brake): (
            Vec<(
                String,
                cairn_common::executor_protocol::OomKillReport,
                Option<u64>,
            )>,
            bool,
        ) = {
            let connections = self.connections.lock();
            let Some(entry) = connections.get(executor_id) else {
                return;
            };
            let memory_brake = memory_brake_exists(entry);
            let total = entry
                .health
                .machine
                .memory
                .value()
                .map(|memory| memory.total_bytes);
            let kills = entry
                .health
                .memory_record
                .oom_kills
                .iter()
                .filter(|kill| {
                    unix_time_ms().saturating_sub(kill.killed_at_unix_ms)
                        <= resource_profiles::RESIDENT_KILL_LEARNING_HORIZON_MS
                })
                .filter_map(|kill| {
                    if !matches!(
                        kill.owner,
                        Some(cairn_common::executor_protocol::LiveUsageSubject::Resident { .. })
                    ) {
                        return None;
                    }
                    let suite = resource_profiles::suite_key(
                        kill.project_id.as_deref()?,
                        None,
                        kill.command_class?,
                    )?;
                    Some((suite, kill.clone(), total))
                })
                .collect();
            (kills, memory_brake)
        };
        for (suite, kill, total) in kills {
            resource_profiles::observe_suite_kill(
                db.clone(),
                &suite,
                context,
                &kill,
                total,
                memory_brake,
            )
            .await;
        }
    }

    pub fn residency_link_is_fresh(&self, executor_id: &str, generation: u64) -> bool {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .is_some_and(|entry| link_silence_ms(entry, unix_time_ms()).is_none())
    }
}

impl<H> FleetRuntime<H> {
    pub async fn release_workspace_residencies(
        &self,
        host: &dyn ResidencyHost,
        executor_id: &str,
        generation: u64,
    ) -> bool {
        use cairn_common::executor_protocol::{ResidencyFence, ResidencyOperation};

        let (selected, fences) = {
            let connections = self.connections.lock();
            let Some(entry) = connections
                .get(executor_id)
                .filter(|entry| entry.generation == generation)
            else {
                return false;
            };
            let fences: Vec<_> = entry
                .occupancy()
                .cells
                .iter()
                .filter_map(|cell| {
                    let residency = cell.residency.as_ref()?;
                    Some(ResidencyFence {
                        holder: residency.holder.clone(),
                        incarnation_id: residency.incarnation_id.clone(),
                        cell_epoch: cell.cell_epoch,
                    })
                })
                .collect();
            (selected_executor(entry), fences)
        };
        let releases = fences.into_iter().map(|fence| {
            self.dispatch_prepared_residency(
                host,
                PreparedResidencyDispatch {
                    selected: selected.clone(),
                    executor_config: ResidencyRuntimeConfig::NotRequired,
                    operation: ResidencyOperation::Release { fence },
                    admission_request: None,
                    object_request: None,
                    object_plane: None,
                },
            )
        });
        futures_util::future::join_all(releases)
            .await
            .into_iter()
            .all(|result| {
                matches!(
                    result,
                    ResidencyResult::Released { .. }
                        | ResidencyResult::Failed {
                            kind: ResidencyFailureKind::NotFound,
                            ..
                        }
                )
            })
    }
}
