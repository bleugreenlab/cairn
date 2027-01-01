use cairn_config::project_source::ConfigRevision;

mod durable;

mod shadow;

#[doc(hidden)]
pub async fn rearm_at_boot(orch: &Orchestrator) {
    durable::rearm(orch).await;
}

pub(super) async fn compact_delivered_backlog(orch: &Orchestrator, db: &Arc<LocalDb>) {
    durable::compact_delivered_backlog(orch, db).await;
}

use super::*;

#[cfg(any(test, feature = "test-utils"))]
static CRASH_AFTER_FOLD: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn crash_after_fold_for_test(id: &str) {
    CRASH_AFTER_FOLD.lock().unwrap().insert(id.to_string());
}

#[cfg(any(test, feature = "test-utils"))]
static CRASH_AFTER_RECORD: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashSet<String>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn crash_after_record_for_test(id: &str) {
    CRASH_AFTER_RECORD.lock().unwrap().insert(id.to_string());
}

#[cfg(any(test, feature = "test-utils"))]
static FOLD_ATTEMPTS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, (usize, usize)>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn count_fold_attempts_for_test(job: &str, storage_failures: usize) {
    FOLD_ATTEMPTS
        .lock()
        .unwrap()
        .insert(job.to_string(), (0, storage_failures));
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn take_fold_attempts_for_test(job: &str) -> usize {
    FOLD_ATTEMPTS
        .lock()
        .unwrap()
        .remove(job)
        .map_or(0, |(attempts, _)| attempts)
}

#[cfg(any(test, feature = "test-utils"))]
static CRASH_AFTER_RAW: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn crash_after_raw_for_test(id: &str) {
    CRASH_AFTER_RAW.lock().unwrap().insert(id.to_string());
}

#[doc(hidden)]
pub fn format_unpublished_fixes(
    folds: &[crate::runs::publication::PublishedSlotDelta],
) -> Option<String> {
    // WHY: A push carries every commit beneath it, so only fixes after the last push are missing.
    let mut missing: Vec<_> = folds
        .iter()
        .rev()
        .filter(|fold| !fold.paths.is_empty())
        .map_while(|fold| Some((fold, fold.unpublished.as_deref()?)))
        .collect();
    missing.reverse();
    let lines = missing
        .into_iter()
        .map(|(fold, error)| {
            format!(
                "\u{26a0}\u{fe0f} fix {} is committed on the branch, but the open pull request \
                 does not have it: {error}. The branch's next push carries it.",
                fold.commit.get(..12).unwrap_or(&fold.commit)
            )
        })
        .collect::<Vec<_>>();
    (!lines.is_empty()).then(|| lines.join("\n"))
}

pub async fn run_write_checks_after_seal(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    cwd: &str,
    tool_use_id: &str,
    target: WriteCheckTarget<'_>,
) -> Option<String> {
    if let (Some(run), WriteCheckTarget::Sealed { branch, commit }) = (run_context, &target) {
        if run.project_id == branch.project_id {
            crate::projects::segment_warmer::start(
                orch,
                &branch.project_id,
                &branch.object_repository_path,
                None,
                commit,
            );
        }
        shadow::start(orch, run, branch, commit);
    }
    run_write_checks_after_seal_for_suite(orch, run_context, cwd, tool_use_id, target, None).await
}

async fn run_write_checks_after_seal_for_suite(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    cwd: &str,
    tool_use_id: &str,
    target: WriteCheckTarget<'_>,
    only_suite: Option<String>,
) -> Option<String> {
    let run_context = run_context?.clone();
    let paced = match crate::execution::pacing::run_paced_origin(orch, &run_context.run_id).await {
        Ok(paced) => paced,
        Err(error) => {
            log::warn!(
                "write checks for run {} could not read their paced origin, so wait deferred: {error}",
                run_context.run_id
            );
            true
        }
    };
    let guard = WriteChecksInFlightGuard::new(orch, &run_context.job_id);
    let claims = orch.lane_claims.open_wave(&run_context.job_id);
    let ticket = Arc::new(
        orch.late_write_checks
            .open(&run_context.job_id, tool_use_id),
    );
    let inline_ticket = ticket.clone();
    let inline_orch = orch.clone();
    let wave_ticket = ticket.clone();
    let late_orch = orch.clone();
    let late_run_id = run_context.run_id.clone();
    let wave_orch = orch.clone();
    let cwd = cwd.to_string();
    let sealed_resolution = target.sealed_resolution();
    let (progress, progress_seen) = tokio::sync::watch::channel(WaveProgress::default());
    let answer = await_write_check_wave(
        guard,
        write_check_wait_bounds(),
        progress_seen,
        async move {
            run_write_checks_after_seal_filtered(
                &wave_orch,
                Some(&run_context),
                &cwd,
                sealed_resolution.as_ref(),
                progress,
                claims,
                &wave_ticket,
                only_suite.as_deref(),
                Some(paced),
            )
            .await
        },
        move |summary| deliver_late_write_check_summary(late_orch, late_run_id, ticket, summary),
    )
    .await;
    if let Some(summary) = &answer {
        if let Ok(db) =
            cairn_core_base::routing::owning_db_for_job(&inline_orch.db, inline_ticket.job_id())
                .await
        {
            let id =
                durable::resolve_key(&db, inline_ticket.job_id(), inline_ticket.wave_id()).await;
            let acknowledged = db.execute("UPDATE write_check_waves SET delivered=1 WHERE id=?1 AND completed=1 AND summary=?2",
                cairn_db::turso::params![id.as_str(), summary.as_str()]).await;
            if matches!(acknowledged, Ok(1)) {
                durable::retry("inline summary receipt", || durable::delivered(&db, &id)).await;
            }
        }
    }
    answer
}

pub enum WriteCheckTarget<'a> {
    Sealed {
        branch: &'a crate::runs::branch::BranchResolution,
        commit: &'a str,
    },
    CurrentHead,
}

impl WriteCheckTarget<'_> {
    #[doc(hidden)]
    pub fn sealed_resolution(&self) -> Option<crate::runs::branch::BranchResolution> {
        match self {
            Self::Sealed { branch, commit } => Some(crate::runs::branch::BranchResolution {
                commit_id: (*commit).to_string(),
                ..(*branch).clone()
            }),
            Self::CurrentHead => None,
        }
    }
}

// WHY: a cell drops a child write that outlasts it, losing the report of a commit that landed.
#[doc(hidden)]
pub fn write_check_wait_bounds() -> InlineWaitBounds {
    use crate::callback::delivery::{inline_wait_budget, serving_inline_child};
    let bounds = WRITE_CHECK_INLINE_WAIT_BOUNDS;
    if !serving_inline_child() {
        return bounds;
    }
    let room = inline_wait_budget(bounds.total);
    InlineWaitBounds {
        start: bounds.start.min(room),
        total: bounds.total.min(room),
    }
}

#[doc(hidden)]
pub async fn deliver_late_write_check_summary(
    orch: Orchestrator,
    run_id: String,
    ticket: Arc<crate::execution::late_write_checks::WaveTicket>,
    summary: String,
) {
    use crate::execution::late_write_checks::LateDisposition;
    use crate::messages::queued::DeliveryUrgency;
    let job_id = ticket.job_id().to_string();
    let owning_db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
        .await
        .ok();
    let durable_id = match &owning_db {
        Some(db) => durable::resolve_key(db, &job_id, ticket.wave_id()).await,
        None => durable::key(&job_id, ticket.wave_id()),
    };
    let superseded = match ticket.settle_late() {
        LateDisposition::Superseded => {
            log::info!(
                "late write-check summary for job {job_id}, wave {}, commit {}: a newer wave superseded it; folded into that wave's summary",
                ticket.wave_id(),
                ticket.commit().unwrap_or("unplanned"),
            );
            if let Some(db) = &owning_db {
                durable::retry("superseded summary custody", || {
                    durable::superseded(db, &durable_id)
                })
                .await;
            }
            return;
        }
        LateDisposition::Deliver(superseded) => superseded,
    };
    let folded_failure = superseded
        .as_ref()
        .is_some_and(|superseded| !superseded.failures.is_empty());
    let mut urgency = if summary.contains('\u{2717}') || folded_failure {
        DeliveryUrgency::Queue
    } else {
        DeliveryUrgency::Passive
    };
    if urgency != DeliveryUrgency::Passive {
        let live = match cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id).await {
            Ok(db) => crate::execution::canonical::fence_for_job(&db, &job_id)
                .await
                .is_ok_and(|fence| !fence.is_superseded()),
            Err(_) => false,
        };
        if !live {
            urgency = DeliveryUrgency::Passive;
        }
    }
    let content = late_write_check_message(
        &LateWave {
            commit: ticket.commit(),
            wave_id: ticket.wave_id(),
            superseded: superseded.as_ref(),
        },
        &summary,
    );
    let key = late_write_check_key(&job_id, ticket.wave_id());
    let delivered = tokio::task::spawn_blocking(move || {
        crate::messages::delivery::queue_system_direct_once(&orch, &run_id, &content, urgency, &key)
    })
    .await;
    match delivered {
        Ok(Ok(())) => {
            if let Some(db) = &owning_db {
                if let Err(error) = durable::delivered(db, &durable_id).await {
                    log::error!("write-wave {durable_id} delivery checkpoint failed: {error}");
                }
            }
        }
        Ok(Err(error)) => {
            log::warn!("late write-check summary for job {job_id} undeliverable: {error}")
        }
        Err(error) => {
            log::warn!("late write-check summary for job {job_id} delivery task failed: {error}")
        }
    }
}

#[doc(hidden)]
pub struct WriteChecksInFlightGuard {
    pub(super) orch: Orchestrator,
    pub(super) job_id: String,
}

impl WriteChecksInFlightGuard {
    #[doc(hidden)]
    pub fn new(orch: &Orchestrator, job_id: &str) -> Self {
        orch.begin_write_checks(job_id);
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::check_result_cache_db_change("update", Some(job_id), None, true),
        );
        Self {
            orch: orch.clone(),
            job_id: job_id.to_string(),
        }
    }
}

impl Drop for WriteChecksInFlightGuard {
    fn drop(&mut self) {
        self.orch.end_write_checks(&self.job_id);
        self.orch
            .pr()
            .merge_inputs_changed(&self.orch, &self.job_id);
        let _ = self.orch.services.emitter.emit(
            "db-change",
            crate::notify::check_result_cache_db_change("update", Some(&self.job_id), None, true),
        );
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn run_write_checks_after_seal_inner(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    cwd: &str,
    sealed_resolution: Option<&crate::runs::branch::BranchResolution>,
    progress: tokio::sync::watch::Sender<WaveProgress>,
    claims: WaveClaims,
    ticket: &crate::execution::late_write_checks::WaveTicket,
) -> Option<String> {
    run_write_checks_after_seal_filtered(
        orch,
        run_context,
        cwd,
        sealed_resolution,
        progress,
        claims,
        ticket,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_write_checks_after_seal_filtered(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    cwd: &str,
    sealed_resolution: Option<&crate::runs::branch::BranchResolution>,
    progress: tokio::sync::watch::Sender<WaveProgress>,
    claims: WaveClaims,
    ticket: &crate::execution::late_write_checks::WaveTicket,
    only_suite: Option<&str>,
    origin: Option<bool>,
) -> Option<String> {
    let run = run_context?;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &run.job_id)
        .await
        .ok()?;
    let id = durable::resolve_key(&db, &run.job_id, ticket.wave_id()).await;
    let _driver = durable::DriverGuard::acquire(&db, &id)?;
    run_owned_write_wave(
        orch,
        run_context,
        cwd,
        sealed_resolution,
        progress,
        claims,
        ticket,
        only_suite,
        origin,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_owned_write_wave(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    cwd: &str,
    sealed_resolution: Option<&crate::runs::branch::BranchResolution>,
    progress: tokio::sync::watch::Sender<WaveProgress>,
    claims: WaveClaims,
    ticket: &crate::execution::late_write_checks::WaveTicket,
    only_suite: Option<&str>,
    origin: Option<bool>,
    preparation: Option<requests::PreparationPermit>,
) -> Option<String> {
    let phase_marks = progress.clone();
    let summary = off_frame(|| {
        drive_write_wave_prepared(
            orch,
            run_context,
            cwd,
            sealed_resolution,
            progress,
            claims,
            ticket,
            only_suite,
            origin,
            preparation,
        )
    })
    .await;
    let completing = std::time::Instant::now();
    off_frame(|| complete_owned_write_wave(orch, run_context, ticket, summary.as_deref())).await;
    phase_marks.send_modify(|current| {
        let since = current.phases.recording_since.unwrap_or(completing);
        current.phases.record_ms = Some(whole_ms(since.elapsed()));
    });
    summary
}

async fn complete_owned_write_wave(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    ticket: &crate::execution::late_write_checks::WaveTicket,
    summary: Option<&str>,
) {
    if let Some(run) = run_context {
        if let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, &run.job_id).await {
            let id = durable::resolve_key(&db, &run.job_id, ticket.wave_id()).await;
            if let Ok(Some(snapshot)) = durable::load(&db, &id).await {
                for index in snapshot.split.fixers {
                    for phase in ["fixer", "convergence"] {
                        let key = format!("{id}:{index}:{phase}");
                        let reason = summary.unwrap_or(
                            "the write wave has completed; this raw phase has no final-tree observation obligation");
                        durable::retry("terminal fixer custody", || {
                            requests::supersede_planned_check_request(
                                orch,
                                &run.project_id,
                                &key,
                                reason,
                            )
                        })
                        .await;
                    }
                }
            }
            loop {
                match durable::complete(&db, &id, summary).await {
                    Ok(()) => break,
                    Err(error) => {
                        log::error!("write-wave {id} retains summary pending checkpoint: {error}");
                        tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY)
                            .await;
                    }
                }
            }
            if summary.is_none() {
                let _ = durable::delivered(&db, &id).await;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(super) fn drive_write_wave<'a>(
    orch: &'a Orchestrator,
    run_context: Option<&'a RunContext>,
    cwd: &'a str,
    sealed_resolution: Option<&'a crate::runs::branch::BranchResolution>,
    progress: tokio::sync::watch::Sender<WaveProgress>,
    claims: WaveClaims,
    ticket: &'a crate::execution::late_write_checks::WaveTicket,
    only_suite: Option<&'a str>,
    origin: Option<bool>,
) -> impl std::future::Future<Output = Option<String>> + 'a {
    drive_write_wave_prepared(
        orch,
        run_context,
        cwd,
        sealed_resolution,
        progress,
        claims,
        ticket,
        only_suite,
        origin,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
async fn drive_write_wave_prepared(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    cwd: &str,
    sealed_resolution: Option<&crate::runs::branch::BranchResolution>,
    progress: tokio::sync::watch::Sender<WaveProgress>,
    mut claims: WaveClaims,
    ticket: &crate::execution::late_write_checks::WaveTicket,
    only_suite: Option<&str>,
    origin: Option<bool>,
    preparation: Option<requests::PreparationPermit>,
) -> Option<String> {
    let tool_use_id = ticket.wave_id();
    let run_context = run_context?;
    let owning_db = cairn_core_base::routing::owning_db_for_job(&orch.db, &run_context.job_id)
        .await
        .ok()?;
    let project_id = owning_db
        .query_text(
            "SELECT project_id FROM jobs WHERE id = ?1",
            (run_context.job_id.clone(),),
        )
        .await
        .ok()??;
    let job_id = run_context.job_id.clone();
    let repo_path = owning_db
        .query_text(
            "SELECT p.repo_path FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
            (job_id,),
        )
        .await
        .ok()??;
    let project_path = std::path::PathBuf::from(repo_path);
    let repo_root = project_path.as_path();

    let wave_id = durable::resolve_key(&owning_db, &run_context.job_id, tool_use_id).await;
    let recovered = durable::retry("snapshot", || durable::load(&owning_db, &wave_id)).await;
    let live_base = match &recovered {
        Some(snapshot) => Some(snapshot.base.clone()),
        None => live_node_base(orch, &run_context.job_id).await,
    };
    let logical = match recovered
        .as_ref()
        .map(|snapshot| &snapshot.logical)
        .or(sealed_resolution)
    {
        Some(resolution) => resolution.clone(),
        None => crate::runs::branch::resolve_current_for_read(
            orch,
            &crate::callback::types::McpCallbackRequest {
                run_id: Some(run_context.run_id.clone()),
                cwd: cwd.to_string(),
                ..Default::default()
            },
        )
        .await
        .ok()?,
    };

    let contract = match &recovered {
        Some(snapshot) => {
            let revision = snapshot
                .planned
                .governing_revision
                .clone()
                .unwrap_or_else(|| {
                    ConfigRevision::InTreeCommit(snapshot.planned.sealed_commit.clone())
                });
            match load_checks_contract_at_revision(
                &owning_db,
                &orch.config_dir,
                &project_id,
                &logical.object_repository_path,
                &logical.commit_id,
                &revision,
            )
            .await
            {
                Ok(contract) => contract,
                Err(error) => {
                    return Some(write_check_planning_infrastructure_failure(
                        &error.manual_diagnostic(&logical.commit_id),
                    ));
                }
            }
        }
        None => match load_write_cadence_checks_contract(
            &owning_db,
            &orch.config_dir,
            &project_id,
            &logical.object_repository_path,
            &logical.commit_id,
        )
        .await
        {
            Ok(Some(contract)) => contract,
            Ok(None) => return None,
            Err(error) => {
                return Some(write_check_planning_infrastructure_failure(
                    &error.manual_diagnostic(&logical.commit_id),
                ));
            }
        },
    };
    let sealed_workspace_check = contract.workspace_check_config();
    let CommitChecksContract {
        contract:
            ChecksContract {
                checks,
                extra_inputs,
                ..
            },
        governing_revision,
        workspace_policy,
        ..
    } = contract;
    if checks.is_empty() {
        return None;
    }
    if let ConfigRevision::InTreeCommit(defining) = &governing_revision {
        assert_eq!(
            defining, &logical.commit_id,
            "write-cadence InTree checks must be defined by the evaluated commit"
        );
    }
    let object_repository = logical.object_repository_path.clone();

    let repository_path = logical.repository_path.clone();
    let planning_base = live_base.unwrap_or_else(|| logical.default_commit_id.clone());
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let planning = WriteWavePlanning {
        jj: jj.clone(),
        repository: repository_path.clone(),
        object_repository: object_repository.clone(),
        head: logical.commit_id.clone(),
        base: planning_base.clone(),
        contract: ChecksContract {
            checks: checks.clone(),
            extra_inputs: extra_inputs.clone(),
            ..Default::default()
        },
        governing_revision: governing_revision.clone(),
        workspace_policy: workspace_policy.clone(),
        db: orch.db.local.clone(),
        project_id: run_context.project_id.clone(),
        job_id: run_context.job_id.clone(),
    };
    let planning_started = std::time::Instant::now();
    let planned = match &recovered {
        Some(snapshot) => match durable::launch_planned(&owning_db, snapshot).await {
            Ok(planned) => Ok(planned),
            Err(error) => {
                return Some(format!(
                    "Checks: \u{2717} write-check recovery: the wave cannot relaunch as it was planned ({error})"
                ));
            }
        },
        None => tokio::task::spawn_blocking(move || {
            plan_write_wave(planning, crate::execution::lint_baseline::in_tree_contract)
        })
        .await
        .ok()??,
    };
    let planning_elapsed = planning_started.elapsed();
    if recovered.is_none() {
        progress.send_modify(|current| {
            current.phases.planning_ms = Some(whole_ms(planning_elapsed));
        });
    }
    let PlannedWriteWave {
        mut keyed,
        tree_hash,
        sealed_commit,
        mut transport,
        ..
    } = match planned {
        Ok(planned) => planned,
        Err(error) => {
            return Some(write_check_planning_infrastructure_failure(&error));
        }
    };
    let only_suite = recovered
        .as_ref()
        .and_then(|snapshot| snapshot.only_suite.as_deref())
        .or(only_suite);
    if let Some(suite) = only_suite {
        keyed.retain(|(plan, _)| plan.name == suite);
        if keyed.is_empty() {
            return None;
        }
    }
    ticket.planned(&sealed_commit);

    log::info!(
        "when:write checks: planned {} check(s) in {}ms; cache-filtering before submission",
        keyed.len(),
        planning_elapsed.as_millis()
    );

    let emitter = orch.services.emitter.clone();
    let notify_run_id = run_context.run_id.clone();
    let notify_tool_use_id = tool_use_id.to_string();
    let timeouts: Vec<u32> = keyed
        .iter()
        .map(|(plan, _)| {
            resolve_check_timeout_ms(checks.get(&plan.name), DEFAULT_WRITE_CHECK_TIMEOUT_MS)
        })
        .collect();
    let cell_env = slot_check_env(jj.shell_env());
    let unknown_name = |plan: &CheckPlan| {
        unknown_executor_name_warning(
            &orch.fleet,
            checks
                .get(&plan.name)
                .and_then(|check| check.executor.as_ref()),
        )
    };
    let miss_indices: Vec<usize> = recovered
        .as_ref()
        .map(|snapshot| snapshot.misses.clone())
        .unwrap_or_else(|| {
            keyed
                .iter()
                .enumerate()
                .filter_map(|(index, (plan, input_hash))| {
                    (only_suite.is_some()
                        || unknown_name(plan).is_some()
                        || needs_execution(
                            orch.db.local.clone(),
                            &run_context.project_id,
                            &governing_revision,
                            plan,
                            input_hash,
                            &cell_env,
                        ))
                    .then_some(index)
                })
                .collect()
        });
    let paced = match recovered.as_ref() {
        Some(snapshot) => snapshot.paced,
        None => origin.unwrap_or(false),
    };
    if recovered.is_none() {
        let snapshot = durable::Snapshot {
            paced,
            run: run_context.clone(),
            cwd: cwd.to_string(),
            logical: logical.clone(),
            base: planning_base.clone(),
            planned: PlannedWriteWave {
                keyed: keyed.clone(),
                tree_hash: tree_hash.clone(),
                sealed_commit: sealed_commit.clone(),
                governing_revision: Some(governing_revision.clone()),
                transport: transport.clone(),
                transport_ref: None,
            },
            misses: miss_indices.clone(),
            only_suite: only_suite.map(str::to_string),
            opened_at_ms: ticket.opened_at_ms(),
            split: split_write_wave(
                &keyed,
                &checks,
                &miss_indices,
                &crate::execution::check_identity::this_platform(),
                &orch
                    .fleet
                    .executor_name_for_text(cairn_config::fleet::COLOCATED_EXECUTOR_ID),
            ),
        };
        durable::retry("snapshot", || {
            durable::save(&owning_db, &wave_id, &snapshot)
        })
        .await;
    }
    claims.claim(
        miss_indices
            .iter()
            .map(|index| lane_key(&run_context.project_id, &keyed[*index])),
        &sealed_commit,
    );
    let phase_marks = progress.clone();
    progress.send_modify(|current| {
        current.phases.suite_count = Some(keyed.len());
        current.phases.dispatch_started_unix_ms = Some(unix_time_ms_for_checks());
    });
    let status_notify = wave_status_notify(
        move |checks, phase_status| {
            let _ = emitter.emit(
                "check-status",
                serde_json::to_value(CheckStatusPayload {
                    run_id: notify_run_id.clone(),
                    tool_use_id: notify_tool_use_id.clone(),
                    checks,
                    phase: phase_status.phase,
                    phase_label: phase_status.label,
                    phase_diagnostic: phase_status.diagnostic,
                })
                .unwrap_or(serde_json::Value::Null),
            );
        },
        progress,
    );
    let status_board = CheckStatusBoard::for_write_wave(
        keyed.iter().map(|(plan, _)| plan.name.clone()),
        status_notify,
    );
    let _published_board = orch
        .write_wave_boards
        .publish(&run_context.job_id, &status_board);
    status_board.set_phase(
        (!miss_indices.is_empty()).then_some("dispatching"),
        (!miss_indices.is_empty()).then_some("dispatching checks"),
        (!miss_indices.is_empty()).then(|| "preparing check request".to_string()),
    );
    for (index, (plan, input_hash)) in keyed.iter().enumerate() {
        if miss_indices.contains(&index) || unknown_name(plan).is_some() {
            continue;
        }
        if let Ok(Some(hit)) = get_check_result(
            orch.db.local.clone(),
            &run_context.project_id,
            &plan.name,
            input_hash,
        ) {
            let parsed = hit
                .target_results_json
                .as_deref()
                .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
            let evidence = run_evidence(&plan.command, hit.passed, parsed.as_ref());
            let annotation = match evidence.reason() {
                Some(_) => evidence.words(),
                None => "cached".to_string(),
            };
            status_board.transition_cached(index, evidence.state().as_str(), Some(annotation));
        }
    }

    let split = recovered
        .as_ref()
        .map(|snapshot| snapshot.split.clone())
        .unwrap_or_else(|| {
            split_write_wave(
                &keyed,
                &checks,
                &miss_indices,
                &crate::execution::check_identity::this_platform(),
                &orch
                    .fleet
                    .executor_name_for_text(cairn_config::fleet::COLOCATED_EXECUTOR_ID),
            )
        });
    phase_marks.send_modify(|current| current.phases.fixer_count = Some(split.fixers.len()));
    let mut ran: HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>> = split
        .refused
        .iter()
        .map(|(index, refusal)| {
            (
                *index,
                Err(CheckExecutionFailure::NotPlaceable(refusal.clone())),
            )
        })
        .collect();
    let requests = match resolve_check_repository(
        orch,
        &run_context.project_id,
        &run_context.job_id,
        repo_root,
    )
    .await
    {
        Ok((repository, store_dir)) => Some(Arc::new(WriteWaveRequests {
            run_context: run_context.clone(),
            cache_authority: logical.clone(),
            repository,
            store_dir,
            checks: checks.clone(),
            timeouts: timeouts.clone(),
            governing_revision: governing_revision.clone(),
            sealed_workspace_check: sealed_workspace_check.clone(),
            cell_env: cell_env.clone(),
            tool_use_id: tool_use_id.to_string(),
            board: status_board.clone(),
            seat: if paced {
                cairn_fleet::seat::CheckSeat::Deferred
            } else {
                cairn_fleet::seat::CheckSeat::Ordinary
            },
        })),
        Err(error) => {
            for index in split.fixers.iter().chain(&split.verifiers) {
                ran.insert(
                    *index,
                    Err(CheckExecutionFailure::substrate(
                        SubstrateFailureShape::Dispatch,
                        error.clone(),
                    )),
                );
            }
            None
        }
    };

    drop(preparation);
    let mut tree_hash = tree_hash;
    let mut commit = sealed_commit.clone();
    let mut folds: Vec<crate::runs::publication::PublishedSlotDelta> = Vec::new();
    let mut withheld: Vec<(String, Vec<String>)> = Vec::new();
    let mut stale: BTreeSet<usize> = BTreeSet::new();
    let mut answered_elsewhere: Vec<ClaimedElsewhere> = Vec::new();
    if let Some(requests) = requests.as_ref() {
        for (position, &index) in split.fixers.iter().enumerate() {
            let fixer = keyed[index].0.name.clone();
            status_board.set_phase(
                Some("dispatching"),
                Some("running fixers"),
                Some(format!(
                    "waiting for {fixer} to fold its fix before the verdicts run"
                )),
            );
            let request = requests.request(
                index,
                &LaneAt {
                    commit: &commit,
                    tree_hash: &tree_hash,
                    keyed: &keyed,
                    transport: &transport,
                },
                keyed[index].0.command.clone(),
                cairn_checks::run::batch::check_stream_id(tool_use_id, index),
            );
            let phase_key = format!("{wave_id}:{index}:fixer");
            let cache_authority = requests.cache_authority_at(&commit);
            let FixerOutcome {
                result,
                delta,
                cell,
            } = fixer_outcome(
                index,
                off_frame(|| {
                    requests::file_planned_check_request(
                        orch,
                        &phase_key,
                        request,
                        requests::WriteLanePhase::Fixer,
                        &cache_authority,
                    )
                })
                .await,
            );
            ran.insert(index, result);
            let Some(delta) = delta else {
                continue;
            };
            #[cfg(any(test, feature = "test-utils"))]
            if CRASH_AFTER_RAW.lock().unwrap().remove(&wave_id) {
                panic!("simulated runner loss after durable raw delta, before publication");
            }
            let Some((request, store_dir)) = cell else {
                return Some(
                    "Checks: \u{2717} write-check fold (the slot publication context was lost)"
                        .into(),
                );
            };
            let prior = durable::retry("fold checkpoint", || {
                requests::load_planned_fold(orch, &run_context.project_id, &phase_key)
            })
            .await;
            let published = match prior {
                Some(outcome) => outcome,
                None => {
                    let (_, since) = durable::retry("filing timestamp", || {
                        requests::planned_filing(orch, &run_context.project_id, &phase_key)
                    })
                    .await;
                    let outcome =
                        durable::retry(&format!("keyed fold publication {phase_key}"), || async {
                            match fold_fixer_delta(
                                orch,
                                FixerFold {
                                    run_context,
                                    repo_root,
                                    cwd,
                                    request: &request,
                                    store_dir: &store_dir,
                                    delta: &delta,
                                    fixer: &fixer,
                                },
                                since,
                            )
                            .await
                            {
                                Ok(published) => Ok(Ok(published)),
                                Err(FixerFoldFailure::Refused(summary)) => Ok(Err(summary)),
                                Err(FixerFoldFailure::Retryable(error)) => Err(error),
                            }
                        })
                        .await;
                    loop {
                        match requests::record_planned_fold(
                            orch,
                            &run_context.project_id,
                            &phase_key,
                            &outcome,
                        )
                        .await
                        {
                            Ok(()) => break,
                            Err(error) => {
                                log::error!(
                                    "write-wave {wave_id} retains fold pending checkpoint: {error}"
                                );
                                tokio::time::sleep(
                                    cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY,
                                )
                                .await;
                            }
                        }
                    }
                    outcome
                }
            };
            let published = match published {
                Ok(published) => published,
                Err(summary) => return Some(summary),
            };
            if !published.withheld.is_empty() {
                withheld.push((fixer.clone(), published.withheld.clone()));
                if published.paths.is_empty() {
                    continue;
                }
            }
            #[cfg(any(test, feature = "test-utils"))]
            if CRASH_AFTER_FOLD.lock().unwrap().remove(&wave_id) {
                panic!("simulated runner loss after a durable fold, before successor planning");
            }
            let cached_rekey = durable::retry("post-fold plan", || {
                durable::rekey(&owning_db, &wave_id, index)
            })
            .await;
            let rekeyed = if let Some(cached) = cached_rekey {
                match cached {
                    Ok(cached) => cached.restore(),
                    Err(error) => {
                        return Some(format!(
                            "Checks: \u{2717} write-check recovery: fold {index}'s plan cannot relaunch as it was planned ({error})"
                        ));
                    }
                }
            } else {
                let rekeyed = rekey_wave_onto_fix(
                    orch,
                    FoldRekey {
                        run_context,
                        checks: &checks,
                        extra_inputs: &extra_inputs,
                        governing_revision: &governing_revision,
                        workspace_policy: workspace_policy.as_ref(),
                        keyed: &keyed,
                        repository: &repository_path,
                        object_repository: &object_repository,
                        base: &planning_base,
                        folded_by: index,
                    },
                    &published,
                    &mut claims,
                )
                .await;
                let rekeyed = match rekeyed {
                    Ok(rekeyed) => rekeyed,
                    Err(error) => {
                        let patch = delta_patch_excerpt(repo_root, &delta);
                        return Some(format!(
                            "Checks: \u{2717} write-check fold ({error})\n```diff\n{patch}\n```"
                        ));
                    }
                };
                durable::retry("post-fold plan", || {
                    durable::save_rekey(&owning_db, &wave_id, index, &rekeyed)
                })
                .await;
                rekeyed
            };
            claims.release(
                rekeyed
                    .invalidated
                    .iter()
                    .map(|lane| lane_key(&run_context.project_id, &keyed[*lane])),
            );
            let unanswered: BTreeSet<usize> = split.fixers[position + 1..]
                .iter()
                .chain(&split.verifiers)
                .chain(split.refused.iter().map(|(lane, _)| lane))
                .copied()
                .collect();
            stale.extend(
                rekeyed
                    .invalidated
                    .into_iter()
                    .filter(|lane| !unanswered.contains(lane)),
            );
            keyed = rekeyed.keyed;
            tree_hash = rekeyed.tree_hash;
            transport = rekeyed.transport;
            commit = published.commit.clone();
            claims.claim(
                split.fixers[position + 1..]
                    .iter()
                    .map(|lane| lane_key(&run_context.project_id, &keyed[*lane])),
                &commit,
            );
            folds.push(published);
        }
    }
    let observation_commit = commit;

    let saved_convergence = durable::retry("convergence checkpoint", || {
        durable::convergence(&owning_db, &wave_id)
    })
    .await;
    let mut rerun_fixers = saved_convergence.clone().unwrap_or_default();
    if !folds.is_empty() {
        if saved_convergence.is_none() {
            for lane in &stale {
                ran.remove(lane);
            }
            let candidates: Vec<usize> = split
                .verifiers
                .iter()
                .chain(&stale)
                .copied()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let (left, answered) = lanes_left_to_run(
                orch.db.local.clone(),
                &mut claims,
                CheckReuseScope {
                    project_id: &run_context.project_id,
                    governing_revision: &governing_revision,
                },
                &keyed,
                &candidates,
                &cell_env,
                FOLD_HANDOFF_WAIT,
            )
            .await;
            answered_elsewhere.extend(answered);
            claims.claim(
                left.iter()
                    .map(|lane| lane_key(&run_context.project_id, &keyed[*lane])),
                &observation_commit,
            );
            rerun_fixers = left
                .into_iter()
                .filter(|lane| {
                    stale.contains(lane)
                        && checks
                            .get(&keyed[*lane].0.name)
                            .is_some_and(|check| check.fixes)
                })
                .collect();
        }
        for lane in &stale {
            ran.remove(lane);
        }
    }
    loop {
        match durable::save_convergence(&owning_db, &wave_id, &rerun_fixers).await {
            Ok(()) => break,
            Err(error) => {
                log::error!("write-wave {wave_id} retains convergence plan: {error}");
                tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY).await;
            }
        }
    }

    if let (false, Some(requests)) = (rerun_fixers.is_empty(), requests.as_ref()) {
        log::info!(
            "when:write checks: a later fold invalidated {:?}; re-running them against {observation_commit}",
            rerun_fixers
                .iter()
                .map(|lane| keyed[*lane].0.name.as_str())
                .collect::<Vec<_>>()
        );
        let at = LaneAt {
            commit: &observation_commit,
            tree_hash: &tree_hash,
            keyed: &keyed,
            transport: &transport,
        };
        let reruns = futures_util::future::join_all(rerun_fixers.iter().map(|&index| {
            let request = requests.request(
                index,
                &at,
                keyed[index].0.command.clone(),
                cairn_checks::run::batch::check_stream_id(tool_use_id, index),
            );
            let phase_key = format!("{wave_id}:{index}:convergence");
            let cache_authority = requests.cache_authority_at(at.commit);
            async move {
                (
                    index,
                    fixer_outcome(
                        index,
                        off_frame(|| {
                            requests::file_planned_check_request(
                                orch,
                                &phase_key,
                                request,
                                requests::WriteLanePhase::Convergence,
                                &cache_authority,
                            )
                        })
                        .await,
                    ),
                )
            }
        }))
        .await;
        let mut rewrote = Vec::new();
        for (index, FixerOutcome { result, delta, .. }) in reruns {
            ran.insert(index, result);
            if let Some(delta) = delta {
                rewrote.push((index, delta));
            }
        }
        if !rewrote.is_empty() {
            let names = rewrote
                .iter()
                .map(|(index, _)| keyed[*index].0.name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            let patches = rewrote
                .iter()
                .map(|(_, delta)| delta_patch_excerpt(repo_root, delta))
                .collect::<Vec<_>>()
                .join("\n");
            return Some(format!(
                "Checks: \u{2717} write-check fix (non-convergent: {names} rewrote the tree again after the fold)\n```diff\n{patches}\n```"
            ));
        }
    }
    if !split.fixers.is_empty() {
        status_board.set_phase(
            Some("dispatching"),
            Some("dispatching checks"),
            Some("preparing check requests".to_string()),
        );
    }

    if let Some(requests) = requests.as_ref() {
        let at = LaneAt {
            commit: &observation_commit,
            tree_hash: &tree_hash,
            keyed: &keyed,
            transport: &transport,
        };
        for &index in &split.fixers {
            let original = format!("{wave_id}:{index}:fixer");
            if stale.contains(&index) {
                durable::retry("stale fixer custody", || requests::supersede_planned_check_request(
                    orch, &run_context.project_id, &original,
                    "a later landed fixer invalidated this result; the convergence phase or a reusable verdict answers the final tree")).await;
                if !rerun_fixers.contains(&index) {
                    continue;
                }
            }
            let key = if rerun_fixers.contains(&index) {
                format!("{wave_id}:{index}:convergence")
            } else {
                original
            };
            let request = requests.request(
                index,
                &at,
                keyed[index].0.command.clone(),
                cairn_checks::run::batch::check_stream_id(tool_use_id, index),
            );
            let mut finalized = durable::retry("final fixer recording", || {
                requests::finalize_planned_check_request(orch, &key, &request)
            })
            .await;
            if let Some(result) = finalized.results.remove(&index) {
                ran.insert(index, result);
            }
        }
    }
    #[cfg(any(test, feature = "test-utils"))]
    if CRASH_AFTER_RECORD.lock().unwrap().remove(&wave_id) {
        panic!("simulated runner loss after final fixer observations, before verifier successors");
    }
    for (index, (plan, _)) in keyed.iter_mut().enumerate() {
        if let Some(warning) = unknown_name(plan) {
            plan.reuse_refusal = Some(warning.clone());
            if !matches!(ran.get(&index), Some(Ok(_))) {
                ran.insert(
                    index,
                    Err(CheckExecutionFailure::UnknownExecutorName(warning)),
                );
            }
        }
    }
    let ran = Arc::new(std::sync::Mutex::new(ran));
    let lane_wave_id = wave_id.clone();
    let lane_orch = orch.clone();
    let lane_commit = observation_commit.clone();
    let lane_tree = tree_hash.clone();
    let lane_keyed = Arc::new(keyed.clone());
    let lane_transport = transport.clone();
    let sealed_coordinates = sealed_coordinates(
        CheckRunCommit {
            evaluated: &observation_commit,
            governing_revision: &governing_revision,
        },
        &tree_hash,
        &keyed,
    );
    let results = run_planned_checks_with_board(
        orch.db.local.clone(),
        &run_context.project_id,
        CheckRunCommit {
            evaluated: &observation_commit,
            governing_revision: &governing_revision,
        },
        &tree_hash,
        run_context.job_id.as_str(),
        &keyed,
        &sealed_coordinates,
        &head_infra_scopes(
            keyed.len(),
            run_context.job_id.as_str(),
            &observation_commit,
        ),
        tool_use_id,
        &CheckProducer::new(CheckConsumer::Write, tool_use_id),
        CheckExecMode::Isolated,
        Some(orch),
        Some(status_board),
        &cell_env,
        only_suite.is_some(),
        move |index, command, stream_id| {
            let wave_id = lane_wave_id.clone();
            let ran = ran.clone();
            let orch = lane_orch.clone();
            let requests = requests.clone();
            let commit = lane_commit.clone();
            let tree_hash = lane_tree.clone();
            let keyed = lane_keyed.clone();
            let transport = lane_transport.clone();
            async move {
                if !command.starts_with(UNCACHED_RETRY_PREFIX) {
                    if let Some(result) = ran.lock().unwrap().remove(&index) {
                        return result;
                    }
                }
                let Some(requests) = requests else {
                    return Err(CheckExecutionFailure::substrate(
                        SubstrateFailureShape::Dispatch,
                        "could not resolve repository for the write check",
                    ));
                };
                let is_retry = command.starts_with(UNCACHED_RETRY_PREFIX);
                let request = requests.request(
                    index,
                    &LaneAt {
                        commit: &commit,
                        tree_hash: &tree_hash,
                        keyed: &keyed,
                        transport: &transport,
                    },
                    command,
                    stream_id,
                );
                let phase = if is_retry { "retry" } else { "verifier" };
                let phase_key = format!("{wave_id}:{index}:{phase}");
                let cache_authority = requests.cache_authority_at(&commit);
                off_frame(|| {
                    requests::file_planned_check_request(
                        &orch,
                        &phase_key,
                        request,
                        requests::WriteLanePhase::Verifier,
                        &cache_authority,
                    )
                })
                .await
                .map_err(|error| {
                    CheckExecutionFailure::substrate(SubstrateFailureShape::Dispatch, error)
                })?
                .results
                .remove(&index)
                .ok_or_else(|| {
                    CheckExecutionFailure::substrate(
                        SubstrateFailureShape::Result,
                        format!("missing write-check outcome for plan index {index}"),
                    )
                })?
            }
        },
        move |_checks| {},
    )
    .await;
    phase_marks.send_modify(|current| {
        current.phases.recording_since = Some(std::time::Instant::now());
    });

    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::check_result_cache_db_change(
            "update",
            Some(run_context.job_id.as_str()),
            Some(run_context.project_id.as_str()),
            true,
        ),
    );

    let verdicts: Vec<(String, bool)> = results
        .iter()
        .filter(|outcome| outcome.passed || outcome.is_genuine_failure())
        .map(|outcome| (outcome.name.clone(), outcome.passed))
        .collect();
    loop {
        match durable::save_verdicts(&owning_db, &wave_id, &verdicts).await {
            Ok(()) => break,
            Err(error) => {
                log::error!("write-wave {wave_id} retains verdict aggregation: {error}");
                tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY).await;
            }
        }
    }
    ticket.recorded(results.iter().filter_map(|outcome| {
        use crate::execution::late_write_checks::LaneVerdict;
        let verdict = if outcome.passed {
            LaneVerdict::Passed
        } else if outcome.is_genuine_failure() {
            LaneVerdict::Failed
        } else {
            return None;
        };
        Some((outcome.name.as_str(), verdict))
    }));
    if results.is_empty() {
        return None;
    }
    let attributions = write_check_attributions(orch, run_context.job_id.as_str(), &results).await;
    let citations = cairn_checks::status::wording::observation_citations(
        &owning_db,
        &run_context.project_id,
        &run_context.project_key,
        results
            .iter()
            .filter_map(|outcome| {
                outcome
                    .recorded
                    .as_ref()
                    .map(|recorded| recorded.id.clone())
            })
            .collect(),
    )
    .await;
    let summary = format!(
        "Checks: {}",
        format_check_summary(&results, &attributions, &citations)
    );
    let summary = match format_answered_elsewhere(&answered_elsewhere) {
        Some(line) => format!("{summary}\n{line}"),
        None => summary,
    };
    let summary = match format_withheld_fixes(&withheld) {
        Some(lines) => format!("{summary}\n{lines}"),
        None => summary,
    };
    if folds.is_empty() {
        return Some(summary);
    }
    let summary = match format_unpublished_fixes(&folds) {
        Some(lines) => format!("{summary}\n{lines}"),
        None => summary,
    };
    let commits: Vec<String> = folds.iter().map(|fold| fold.commit.clone()).collect();
    let paths: Vec<String> = folds
        .iter()
        .flat_map(|fold| fold.paths.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    Some(format_fixed_batch_summary(&summary, &commits, &paths))
}

#[doc(hidden)]
pub struct WriteWaveRequests {
    pub cache_authority: crate::runs::branch::BranchResolution,
    pub run_context: RunContext,
    pub repository: String,
    pub store_dir: PathBuf,
    pub checks: HashMap<String, CheckCommand>,
    pub timeouts: Vec<u32>,
    pub governing_revision: ConfigRevision,
    pub sealed_workspace_check: Option<cairn_common::executor_protocol::WorkspaceCheckConfig>,
    pub cell_env: Vec<(String, String)>,
    pub tool_use_id: String,
    pub board: CheckStatusBoard,
    pub seat: cairn_fleet::seat::CheckSeat,
}

impl WriteWaveRequests {
    fn cache_authority_at(&self, published_commit: &str) -> crate::runs::branch::BranchResolution {
        let mut authority = self.cache_authority.clone();
        authority.commit_id = published_commit.to_owned();
        authority
    }

    #[doc(hidden)]
    pub fn request(
        &self,
        index: usize,
        at: &LaneAt<'_>,
        command: String,
        stream_id: String,
    ) -> PlannedCheckRequest {
        let (plan, input_hash) = &at.keyed[index];
        let configured = self
            .checks
            .get(&plan.name)
            .expect("planned check must retain its configured definition");
        let context = &self.run_context;
        PlannedCheckRequest {
            producer: CheckProducer::new(CheckConsumer::Write, &self.tool_use_id),
            project_id: context.project_id.clone(),
            repository: self.repository.clone(),
            store_dir: self.store_dir.clone(),
            sealed_commit: at.commit.to_string(),
            requesting_job_id: context.job_id.clone(),
            owner: cairn_common::executor_protocol::CellOwnerRef {
                project_id: context.project_id.clone(),
                project_key: Some(context.project_key.clone()),
                issue_number: context.issue_number,
                job_id: Some(context.job_id.clone()),
                execution_seq: context.exec_seq,
                node_kind: context.job_name.clone(),
            },
            priority: CellPriority::WriteCheck,
            env: self.cell_env.clone(),
            item: PlannedCheckBatchItem {
                explicit_executor_name: None,
                sealed_workspace_check: self.sealed_workspace_check.clone(),
                recording_plan: Some(CheckAdoptionRecordingPlan::new(
                    plan,
                    &crate::execution::cache::SealedCheckCoordinate::new(
                        at.commit,
                        self.governing_revision.clone(),
                        at.tree_hash,
                        input_hash,
                    ),
                    &context.job_id,
                    &self.tool_use_id,
                    &self.cell_env,
                    &CheckProducer::new(CheckConsumer::Write, &self.tool_use_id),
                )),
                index,
                name: plan.name.clone(),
                input_hash: input_hash.clone(),
                resource_identity: CheckResourceIdentityInput::Configured {
                    name: plan.name.clone(),
                    check: configured.clone(),
                    memory_class: plan.memory_class,
                },
                command,
                stream_id,
                env: self.cell_env.clone(),
                transport: transport_for_check(&plan.name, at.transport),
                verdict_environment_names: plan.verdict_environment_names.clone(),
                timeout_ms: self.timeouts[index].into(),
                executor: configured.executor.clone(),
                verdict_platforms: crate::execution::check_identity::verdict_platforms(configured),
                resource_class: plan.resource_class,
                infra_scopes: InfraScopes::head_only(&context.job_id, at.commit),
                avoid_executor_ids: Vec::new(),
            },
            run_context: Some(context.clone()),
            status_board: Some(self.board.for_lane(index)),
            on_complete: None,
            seat: self.seat.clone(),
            publication: None,
        }
    }
}

#[doc(hidden)]
pub struct FixerFold<'a> {
    pub run_context: &'a RunContext,
    pub repo_root: &'a Path,
    pub cwd: &'a str,
    pub request: &'a CellRequest,
    pub store_dir: &'a Path,
    pub delta: &'a cairn_common::executor_protocol::MutationDelta,
    pub fixer: &'a str,
}

#[doc(hidden)]
pub enum FixerFoldFailure {
    Refused(String),
    Retryable(String),
}

#[doc(hidden)]
pub async fn fold_fixer_delta(
    orch: &Orchestrator,
    fold: FixerFold<'_>,
    since: i64,
) -> Result<crate::runs::publication::PublishedSlotDelta, FixerFoldFailure> {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some((attempts, storage_failures)) = FOLD_ATTEMPTS
        .lock()
        .unwrap()
        .get_mut(&fold.run_context.job_id)
    {
        *attempts += 1;
        if *storage_failures > 0 {
            *storage_failures -= 1;
            return Err(FixerFoldFailure::Retryable(
                "resolve write-check fold database: injected storage failure".into(),
            ));
        }
    }
    let author = PublicationIdentity::new("Cairn checks", "checks@cairn.local");
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &fold.run_context.job_id)
        .await
        .map_err(|error| {
            FixerFoldFailure::Retryable(format!("resolve write-check fold database: {error}"))
        })?;
    let job_id = fold.run_context.job_id.clone();
    let branch = match db
        .query_text("SELECT branch FROM jobs WHERE id = ?1", (job_id,))
        .await
    {
        Ok(Some(branch)) => branch,
        Ok(None) => {
            return Err(FixerFoldFailure::Refused(
                "Checks: \u{2717} write-check fold (logical branch is absent)".into(),
            ));
        }
        Err(error) => {
            return Err(FixerFoldFailure::Retryable(format!(
                "resolve write-check logical branch: {error}"
            )));
        }
    };
    match crate::runs::branch::publication_authority(
        &orch.db,
        &fold.run_context.job_id,
        Some(&fold.run_context.run_id),
        Some(&branch),
    )
    .await
    {
        crate::runs::branch::PublicationAuthority::Authorized => {}
        crate::runs::branch::PublicationAuthority::Retired(reason) => {
            return Err(FixerFoldFailure::Refused(format!(
                "Checks: ✗ write-check fold (job retired before the fold's outcome was recorded; not determined. {reason})"
            )));
        }
        crate::runs::branch::PublicationAuthority::Unsettled(unsettled) => {
            return Err(FixerFoldFailure::Retryable(unsettled.to_string()));
        }
        crate::runs::branch::PublicationAuthority::Unknown(reason) => {
            return Err(FixerFoldFailure::Retryable(reason));
        }
    }
    let withheld = crate::orchestrator::conflict_session::pending_conflict_paths(&db, &branch)
        .await
        .map_err(|error| {
            FixerFoldFailure::Retryable(format!(
                "read the branch's pending conflict before folding: {error}"
            ))
        })?;
    use crate::runs::publication::CheckDeltaRefusal;
    let message = format!("fix: apply {} write-check changes", fold.fixer);
    let published = off_frame(|| {
        crate::runs::publication::publish_and_seal_slot_delta_replayable(
            orch,
            fold.store_dir,
            fold.request,
            fold.delta,
            &branch,
            &message,
            Some(&author),
            since,
            &withheld,
        )
    })
    .await;
    let mut published = match published {
        Ok(Some(published)) => published,
        Ok(None) => {
            return Err(FixerFoldFailure::Refused(
                "Checks: \u{22EF} superseded — the branch advanced before this wave's fix landed. \
                 The stale fix was discarded without changing the branch or recording verdicts. \
                 Read cairn:~/checks for the branch's current verdicts."
                    .into(),
            ));
        }
        Err(CheckDeltaRefusal::Retryable(error)) => {
            return Err(FixerFoldFailure::Retryable(error));
        }
        Err(CheckDeltaRefusal::Spent(error)) => {
            log::warn!(
                "write checks discarded {}'s fix for job {}: {error}",
                fold.fixer,
                fold.run_context.job_id
            );
            let patch = delta_patch_excerpt(fold.repo_root, fold.delta);
            let patch = if patch.trim().is_empty() {
                String::new()
            } else {
                format!("\n```diff\n{patch}\n```")
            };
            return Err(FixerFoldFailure::Refused(format!(
                "Checks: \u{2717} write-check fold ({fixer}'s fix was not published: {error}). \
                 To apply it, run the `{fixer}` check's command and commit what it changes.{patch}",
                fixer = fold.fixer,
            )));
        }
    };
    log::info!(
        "write checks published {}'s fix commit {} for {} path(s), patch_bytes={}",
        fold.fixer,
        published.commit,
        published.paths.len(),
        published.patch.len()
    );
    let _ = orch.services.emitter.emit(
        "worktree-changed",
        serde_json::json!({"path": fold.cwd, "source": "write-check-fix"}),
    );
    if let Ok(db) =
        cairn_core_base::routing::owning_db_for_job(&orch.db, &fold.run_context.job_id).await
    {
        crate::routes::file_changes::record_file_changes(
            orch,
            db,
            &fold.run_context.job_id,
            &crate::routes::file_changes::file_changes_from_patch(&published.patch),
        )
        .await;
    }
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::check_result_cache_db_change(
            "invalidate",
            Some(fold.run_context.job_id.as_str()),
            None,
            true,
        ),
    );
    if !published.paths.is_empty() {
        published.unpublished = off_frame(|| {
            crate::orchestrator::base_advance::publish_carried_branch(
                orch,
                &fold.run_context.project_id,
                &fold.run_context.job_id,
                fold.store_dir,
                &branch,
                crate::orchestrator::BatchAdmission::None,
            )
        })
        .await
        .err();
        if let Some(error) = &published.unpublished {
            log::warn!(
                "{}'s fix commit {} on `{branch}` did not reach its open pull request: {error}",
                fold.fixer,
                published.commit
            );
        }
    }
    Ok(published)
}

pub(super) struct FoldRekey<'a> {
    pub(super) run_context: &'a RunContext,
    pub(super) checks: &'a HashMap<String, CheckCommand>,
    pub(super) extra_inputs: &'a HashMap<String, Vec<String>>,
    pub(super) governing_revision: &'a ConfigRevision,
    pub(super) workspace_policy:
        Option<&'a crate::config::project_settings::ExecutionProjectPolicy>,
    pub(super) keyed: &'a [(CheckPlan, String)],
    pub(super) repository: &'a Path,
    pub(super) object_repository: &'a Path,
    pub(super) base: &'a str,
    pub(super) folded_by: usize,
}

pub(super) async fn rekey_wave_onto_fix(
    orch: &Orchestrator,
    fold: FoldRekey<'_>,
    fix: &crate::runs::publication::PublishedSlotDelta,
    claims: &mut WaveClaims,
) -> Result<FixedWave, String> {
    let planning = FixReplanning {
        jj: cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        repository: fold.repository.to_path_buf(),
        object_repository: fold.object_repository.to_path_buf(),
        base: fold.base.to_string(),
        head: fix.commit.clone(),
        checks: fold.checks.clone(),
        extra_inputs: fold.extra_inputs.clone(),
        governing_revision: fold.governing_revision.clone(),
        workspace_policy: fold.workspace_policy.cloned(),
        plans: fold.keyed.iter().map(|(plan, _)| plan.clone()).collect(),
        keys_before: fold.keyed.iter().map(|(_, key)| key.clone()).collect(),
        folded_by: fold.folded_by,
        fixed_paths: fix.paths.clone(),
        fix_landed_on_tested_base: fix.landed_on_tested_base,
        db: orch.db.local.clone(),
        project_id: fold.run_context.project_id.clone(),
    };
    let (keyed, invalidated, tree_hash, transport) = tokio::task::spawn_blocking(move || {
        replan_onto_fix(planning, crate::execution::lint_baseline::in_tree_contract)
    })
    .await
    .map_err(|error| format!("join the post-fix planning unit: {error}"))??;
    claims.release(
        invalidated
            .iter()
            .map(|index| lane_key(&fold.run_context.project_id, &fold.keyed[*index])),
    );
    Ok(FixedWave {
        keyed,
        tree_hash,
        invalidated,
        transport,
    })
}
