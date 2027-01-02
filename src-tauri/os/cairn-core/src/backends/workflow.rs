use cairn_fleet::handle::ResidencyRoutesFleetExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::run_state::{resolve_run_db, transition_run_to_live};
use crate::models::RunStatus;
use crate::orchestrator::session::insert_error_event;
use crate::orchestrator::Orchestrator;
use cairn_common::process_exit::{describe_exit, ended_by_sigterm};
use cairn_common::security::StderrTail;
use cairn_common::wire_vocabulary::ResidentRuntimeAsset;

const WORKFLOW_BACKEND_NAME: &str = "Workflow";
#[derive(Debug, Clone, Copy, Default)]
#[doc(hidden)]
pub struct ScriptExit {
    pub code: Option<i32>,
    pub signal: Option<i32>,
    pub executor_lost: bool,
}

impl ScriptExit {
    fn succeeded(&self) -> bool {
        self.code == Some(0) && !self.executor_lost
    }

    pub fn a_stop_explains_it(&self) -> bool {
        self.executor_lost || ended_by_sigterm(self.code, self.signal)
    }

    fn summary(&self) -> String {
        if self.executor_lost {
            return "Workflow script ended because the executor running it stopped.".to_string();
        }
        if self.succeeded() {
            return "Workflow script exited 0 without writing its output artifact.".to_string();
        }
        let was = if self.code.is_none() && self.signal.is_some() {
            "was "
        } else {
            ""
        };
        format!(
            "Workflow script {was}{}.",
            describe_exit(self.code, self.signal)
        )
    }
}

#[derive(Default)]
struct WorkflowProcessEvents {
    confirmed_generation: Option<u64>,
    observed_generation: u64,
    early_exit: Option<ScriptExit>,
    stderr: Option<StderrTail>,
}

impl WorkflowProcessEvents {
    fn accepts(&mut self, generation: u64) -> bool {
        if let Some(expected) = self.confirmed_generation {
            if generation != expected {
                return false;
            }
        } else if generation < self.observed_generation {
            return false;
        }
        if generation != self.observed_generation {
            self.observed_generation = generation;
            self.early_exit = None;
            self.stderr = None;
        }
        true
    }
}

pub struct WorkflowSpawnParams {
    pub run_id: String,
    pub workflow_id: String,
    pub project_id: String,
    pub repository_path: PathBuf,
    pub anchor_branch: String,
    pub branch_mode: String,
    pub package_path: PathBuf,
    pub script_path: PathBuf,
    pub args_json: String,
    pub turn_id: String,
    pub session_id: Option<String>,
    pub output_name: String,
    pub replace_existing: bool,
}

pub(crate) const MACHINE_RETURN_PACE: Duration = Duration::from_secs(2);

pub async fn spawn_workflow_process(
    orch: &Orchestrator,
    params: WorkflowSpawnParams,
) -> Result<(), String> {
    start_workflow_process(orch, params, false, &mut None)
        .await
        .map_err(StartRefusal::into_error)
}

pub(crate) enum StartRefusal {
    Failed(String),
    Unreadable(String),
}

impl From<String> for StartRefusal {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl StartRefusal {
    pub(crate) fn into_error(self) -> String {
        match self {
            Self::Failed(error) | Self::Unreadable(error) => error,
        }
    }
}

pub(crate) fn claim_launch(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
) -> crate::orchestrator::JobLaunchClaim {
    let launch_lock = orch.job_launch_lock(job_id);
    let _launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    orch.claim_job_launch(job_id, run_id)
}

async fn start_still_wanted(
    run_db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
    startup_rerun: bool,
) -> Result<(), StartRefusal> {
    match crate::execution::jobs::workflow::start_ended_by(run_db, run_id, startup_rerun).await {
        Ok(None) => Ok(()),
        Ok(Some(ended)) => Err(StartRefusal::Failed(ended)),
        Err(error) if startup_rerun => Err(StartRefusal::Unreadable(error)),
        Err(error) => {
            log::warn!("workflow run {run_id} starts without checking for a stop: {error}");
            Ok(())
        }
    }
}

// WHY: Just after a start the fleet refuses a home whose machine has not reattached yet instead of
// queueing for it, so a startup re-run asks again while the refusal is one the fleet calls temporary.
async fn acquire_for_startup_rerun(
    orch: &Orchestrator,
    run_db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
    request: cairn_common::executor_protocol::ResidencyAcquireRequest,
    fenced_spawn: bool,
) -> Result<cairn_common::executor_protocol::ResidencyFence, StartRefusal> {
    let mut announced = false;
    loop {
        start_still_wanted(run_db, run_id, true).await?;
        match cairn_fleet::residency::acquire(orch, request.clone(), fenced_spawn).await {
            Ok(fence) => return Ok(fence),
            Err(refusal)
                if refusal.verdict.is_capacity()
                    && orch.fleet.runner_stopping_since().is_none()
                    && cairn_fleet::unix_time_ms() < request.wait_horizon_unix_ms =>
            {
                if !std::mem::replace(&mut announced, true) {
                    log::info!(
                        "workflow run {run_id} waits for its machine: {}",
                        refusal.diagnostic
                    );
                }
                tokio::time::sleep(MACHINE_RETURN_PACE).await;
            }
            Err(refusal) => return Err(refusal.diagnostic.into()),
        }
    }
}

// WHY: The launch claim keeps the reaper and concurrent resumes out during cold provisioning. Claims
// do not nest, so a caller that keeps the attempt open after a refusal lends its own.
pub(crate) async fn start_workflow_process(
    orch: &Orchestrator,
    params: WorkflowSpawnParams,
    startup_rerun: bool,
    launch_claim: &mut Option<crate::orchestrator::JobLaunchClaim>,
) -> Result<(), StartRefusal> {
    use cairn_common::executor_protocol::*;
    use cairn_common::wire_vocabulary::CellPriority;
    use std::sync::atomic::{AtomicBool, Ordering};

    let run_db = resolve_run_db(WORKFLOW_BACKEND_NAME, orch, &params.run_id)?;
    if launch_claim.is_none() {
        *launch_claim = run_job_id(&run_db, &params.run_id)
            .await
            .map_err(StartRefusal::Unreadable)?
            .map(|job_id| claim_launch(orch, &job_id, &params.run_id));
    }
    let fenced = cairn_core_base::services::sandbox::sandbox_applies(
        crate::authorization::fence::fence_policy_for_run(orch, &params.run_id)
            .await
            .map_err(|reason| {
                format!("the workflow was not started: its fence could not be read: {reason}")
            })?,
    );
    let output_name = params.output_name.clone();
    let tip = cairn_fleet::residency::resolve_logical_commit(
        orch,
        &params.repository_path,
        &params.anchor_branch,
    )
    .await?;
    let holder = ResidencyHolder::Workflow {
        run_id: params.run_id.clone(),
    };
    let allowed = crate::fleet::unfenced::for_resident(
        orch,
        fenced,
        crate::runs::batches::sandbox_policy::RunCheckout::AgentOwned,
        &holder,
        None,
    )
    .await;
    let fenced_spawn = fenced && allowed.is_none();
    if fenced_spawn {
        leave_home_that_cannot_fence(orch, &holder, &params.run_id).await?;
    }
    let request = ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder,
        owner_ref: None,
        selector: None,
        executor: None,
        repository: RepositoryLocator::ColocatedPath {
            project_id: params.project_id.clone(),
            repository_id: params.project_id.clone(),
            absolute_path: params.repository_path.to_string_lossy().into_owned(),
        },
        initial_base_commit: tip.clone(),
        footprint: ResidencyFootprint {
            memory_bytes: 256 * 1024 * 1024,
            disk_growth_bytes: 1024 * 1024 * 1024,
        },
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: 30_000,
            reclaim_grace_ms: 10_000,
        },
        priority: CellPriority::AgentInteractive,
        // WHY: Cold checkout provisioning can exceed a per-run wait; use the machine-wide bound.
        wait_horizon_unix_ms: cairn_fleet::purpose::default_wait_horizon_unix_ms(
            &crate::config::settings::load_fleet(&orch.config_dir),
        ),
        waiting_since_unix_ms: cairn_fleet::unix_time_ms(),
    };
    let fence = if startup_rerun {
        acquire_for_startup_rerun(orch, &run_db, &params.run_id, request, fenced_spawn).await?
    } else {
        cairn_fleet::residency::acquire(orch, request, fenced_spawn)
            .await
            .map_err(|refusal| refusal.diagnostic)?
    };
    // WHY: Reacquiring a lease preserves processes. Stop the old one before subscribing
    // so its exit cannot settle the replacement.
    if params.replace_existing {
        if let Err(error) = cairn_fleet::residency::stop(orch, &fence, &params.run_id).await {
            let _ = cairn_fleet::residency::release(orch, &fence).await;
            return Err(error.into());
        }
    }
    if let Err(error) = cairn_fleet::residency::refresh(orch, &fence, &tip).await {
        let _ = cairn_fleet::residency::release(orch, &fence).await;
        return Err(error.into());
    }
    let assets = workflow_runtime_assets(&params.package_path)?;
    let entry = params
        .script_path
        .strip_prefix(&params.package_path)
        .map_err(|_| "workflow entry is outside its package".to_string())?
        .to_string_lossy()
        .replace('\\', "/");
    let process_events = Arc::new(Mutex::new(WorkflowProcessEvents::default()));
    let finished = Arc::new(AtomicBool::new(false));
    let (event_orch, event_fence, event_key) = (orch.clone(), fence.clone(), params.run_id.clone());
    let event_finished = finished.clone();
    let event_process_events = process_events.clone();
    let session_id = params.session_id.clone();
    let event_output_name = output_name.clone();
    let subscription_slot = Arc::new(Mutex::new(
        None::<cairn_fleet::resident_relay::ResidentProcessSubscription>,
    ));
    let event_subscription = subscription_slot.clone();
    let subscription = orch.fleet.subscribe_resident_process_events(move |event| {
        if event.holder != event_fence.holder
            || event.incarnation_id != event_fence.incarnation_id
            || event.cell_epoch != event_fence.cell_epoch
            || event.process_key != event_key
        {
            return;
        }
        let mut pending = event_process_events.lock().unwrap();
        if !pending.accepts(event.process_generation) || event_finished.load(Ordering::Acquire) {
            return;
        }
        match event.event {
            ResidentProcessEventKind::Output { stream, data, .. } => {
                let text = String::from_utf8_lossy(&data);
                if stream == ResidentProcessStream::Stderr {
                    pending
                        .stderr
                        .get_or_insert_with(StderrTail::default)
                        .push(&data);
                    log::error!("workflow stderr: {text}")
                } else if stream == ResidentProcessStream::Stdout {
                    log::info!("workflow stdout: {text}")
                }
            }
            ResidentProcessEventKind::State {
                status:
                    ResidentProcessStatus::Exited {
                        exit_code,
                        exit_signal,
                        executor_lost,
                        ..
                    },
            } => {
                let exit = ScriptExit {
                    code: exit_code,
                    signal: exit_signal,
                    executor_lost,
                };
                if pending.confirmed_generation.is_none() {
                    pending.early_exit = Some(exit);
                    return;
                }
                event_finished.store(true, Ordering::Release);
                let stderr = pending.stderr.take();
                drop(pending);
                let (orch, fence, run_id, session_id, output_name) = (
                    event_orch.clone(),
                    event_fence.clone(),
                    event_key.clone(),
                    session_id.clone(),
                    event_output_name.clone(),
                );
                let subscription = event_subscription.clone();
                cairn_common::task::spawn(async move {
                    drop(subscription.lock().unwrap().take());
                    settle_script_exit(&orch, &run_id, session_id, output_name, exit, stderr).await;
                    // WHY: Clearing the lease before finalization lets the stale-run reaper win.
                    orch.process_state.clear_workflow_lease(&run_id);
                    let _ = cairn_fleet::residency::release(&orch, &fence).await;
                });
            }
            _ => {}
        }
    });
    let loader = format!(
        "await import(process.env.CAIRN_RUNTIME_ASSETS + \"/workflow/{}\")",
        entry.replace('"', "\\\"")
    );
    let started = async {
        let unfenced = crate::fleet::unfenced::on_landing(
            orch,
            fenced,
            allowed.as_ref(),
            &fence.holder,
            &format!("workflow `{}`", params.workflow_id),
        )
        .await?;
        let executor_id = unfenced
            .as_ref()
            .map(|machine| machine.executor_id.as_str());
        crate::execution::jobs::mark_workflow_unfenced(&orch.db.local, &params.run_id, executor_id)
            .await?;
        Ok::<_, String>(unfenced)
    };
    let unfenced = match started.await {
        Ok(unfenced) => unfenced,
        Err(error) => {
            cairn_fleet::residency::rollback(orch, &fence, &params.run_id).await;
            return Err(error.into());
        }
    };
    let sandbox_mode = if fenced && unfenced.is_none() {
        ProcessSandboxMode::Confined
    } else {
        ProcessSandboxMode::CredentialFloor
    };
    let placed = orch.fleet.residency_route_executor(&fence.holder);
    let routed = match workflow_runtime_env(
        orch,
        &fence.holder,
        placed.as_deref(),
        &params.run_id,
        params.args_json,
        params.output_name,
    ) {
        Ok(routed) => routed,
        Err(error) => {
            cairn_fleet::residency::rollback(orch, &fence, &params.run_id).await;
            return Err(format!("failed to start workflow process: {error}").into());
        }
    };
    // WHY: Acquiring and refreshing can take minutes, long enough for a stop or a closed issue.
    if let Err(ended) = start_still_wanted(&run_db, &params.run_id, startup_rerun).await {
        cairn_fleet::residency::rollback(orch, &fence, &params.run_id).await;
        return Err(ended);
    }
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: params.run_id.clone(),
                kind: ResidentProcessKind::WorkflowRuntime {
                    workflow: params.workflow_id.clone(),
                },
                reservation: Some(ResourceReservation {
                    stated: None,
                    memory_bytes: 0,
                    disk_growth_bytes: 0,
                    concurrency_units: 1,
                    source: ResourceReservationSource::Declared,
                    measured_peak_bytes: None,
                    cargo_worker_demand_bytes: None,
                    test_phase: None,
                    admission: Default::default(),
                }),
                process: Box::new(ResidentProcessSpec {
                    secret_env: Default::default(),
                    preview: None,
                    stdout_framing: ResidentStreamFraming::Bytes,
                    runtime_packages: Vec::new(),
                    program: "bun".into(),
                    args: vec!["-e".into(), loader],
                    launch_command: None,
                    cwd: if params.branch_mode == "inherit" {
                        String::new()
                    } else {
                        "runtime-assets/workflow".into()
                    },
                    cwd_root: if params.branch_mode == "inherit" {
                        ResidentProcessCwdRoot::Checkout
                    } else {
                        ResidentProcessCwdRoot::ResidencyScratch
                    },
                    env: routed.env,
                    sandbox_mode,
                    sandbox_policy: None,
                    runtime_assets: assets,
                    io: ResidentProcessIoMode::Pipe,
                    node_scratch: None,
                    relay: Some(routed.relay),
                }),
            },
        )
        .await;
    let ResidencyResult::State { cell } = result else {
        cairn_fleet::residency::rollback(orch, &fence, &params.run_id).await;
        return Err(format!("failed to start workflow process: {result:?}").into());
    };
    let Some(process_generation) = cell
        .occupancy
        .processes
        .get(&params.run_id)
        .map(|p| p.generation)
    else {
        cairn_fleet::residency::rollback(orch, &fence, &params.run_id).await;
        return Err("workflow start returned no process generation"
            .to_string()
            .into());
    };
    orch.process_state
        .bind_workflow_lease(params.run_id.clone(), fence.clone());
    // WHY: A stop settles the run before it looks for the lease. Read after binding, so a stop that
    // found no lease is seen here and a later one finds the lease.
    if let Err(ended) = start_still_wanted(&run_db, &params.run_id, startup_rerun).await {
        cairn_fleet::residency::rollback(orch, &fence, &params.run_id).await;
        orch.process_state.clear_workflow_lease(&params.run_id);
        return Err(ended);
    }
    drop(launch_claim.take());
    let _ = transition_run_to_live(WORKFLOW_BACKEND_NAME, orch, &run_db, &params.run_id);
    let _ = crate::execution::jobs::start_turn(orch, &params.turn_id, &params.run_id);
    if let Some(machine) = &unfenced {
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch,
            &params.run_id,
            params.session_id.as_deref(),
            Some(&params.turn_id),
            &machine.note(),
            serde_json::json!({ "unfenced_executor_id": machine.executor_id }),
        ) {
            log::warn!(
                "workflow run {} could not record that it has no sandbox: {error}",
                params.run_id
            );
        }
    }
    // WHY: A short-lived script can exit before StartProcess returns. Bind the run
    // and turn before claiming its buffered exit under the event lock.
    let early_exit = {
        let mut pending = process_events.lock().unwrap();
        pending.confirmed_generation = Some(process_generation);
        pending.accepts(process_generation);
        pending.early_exit.take().map(|exit| {
            finished.store(true, Ordering::Release);
            (exit, pending.stderr.take())
        })
    };
    if let Some((exit, stderr)) = early_exit {
        settle_script_exit(
            orch,
            &params.run_id,
            params.session_id.clone(),
            output_name,
            exit,
            stderr,
        )
        .await;
        orch.process_state.clear_workflow_lease(&params.run_id);
        let _ = cairn_fleet::residency::release(orch, &fence).await;
        return Ok(());
    }
    *subscription_slot.lock().unwrap() = Some(subscription);
    if finished.load(Ordering::Acquire) {
        drop(subscription_slot.lock().unwrap().take());
    }
    let renew_orch = orch.clone();
    cairn_common::task::spawn(async move {
        while !finished.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_secs(10)).await;
            if finished.load(Ordering::Acquire)
                || cairn_fleet::residency::renew(&renew_orch, &fence)
                    .await
                    .is_err()
            {
                break;
            }
        }
    });
    Ok(())
}

// WHY: a workflow's environment holds only the process this start replaces, so nothing else is
// lost by giving it up. Reacquiring it would keep the workflow on a machine that can't fence it.
async fn leave_home_that_cannot_fence(
    orch: &Orchestrator,
    holder: &cairn_common::executor_protocol::ResidencyHolder,
    run_id: &str,
) -> Result<(), String> {
    let stranded = orch
        .fleet
        .residency_route_executor(holder)
        .is_some_and(|executor_id| orch.fleet.fence_gap(&executor_id).is_some());
    let Some(fence) = stranded
        .then(|| orch.fleet.residency_fence(holder))
        .flatten()
    else {
        return Ok(());
    };
    cairn_fleet::residency::stop(orch, &fence, run_id).await?;
    cairn_fleet::residency::release(orch, &fence).await
}

pub(crate) fn workflow_runtime_env(
    orch: &Orchestrator,
    holder: &cairn_common::executor_protocol::ResidencyHolder,
    placed: Option<&str>,
    run_id: &str,
    args_json: String,
    output_name: String,
) -> Result<cairn_fleet::residency::RoutedResidentEnv, String> {
    cairn_fleet::residency::route_resident_callbacks_on(
        orch,
        placed,
        holder,
        run_id,
        cairn_fleet::resident_relay::RegisteredAuthority::Run {
            run_id: Some(run_id.to_string()),
        },
        vec![
            ("CAIRN_RUN_ID".into(), run_id.to_string()),
            ("CAIRN_ENV".into(), cairn_common::paths::env_str().into()),
            ("CAIRN_WORKFLOW_ARGS".into(), args_json),
            ("CAIRN_WORKFLOW_OUTPUT".into(), output_name),
        ],
    )
}

fn workflow_runtime_assets(package: &Path) -> Result<Vec<ResidentRuntimeAsset>, String> {
    let mut assets = Vec::new();
    crate::runtime::collect_package_assets(package, Path::new("workflow"), &mut assets)?;
    crate::runtime::collect_runtime_package(
        "harness",
        Path::new("workflow/node_modules/@cairn/harness"),
        &mut assets,
    )?;
    crate::runtime::collect_runtime_package(
        "sdk",
        Path::new("workflow/node_modules/@cairn/sdk"),
        &mut assets,
    )?;
    cairn_common::runtime::validate_runtime_assets(&assets)
        .map_err(|error| format!("workflow package and runtime rejected: {error}"))?;
    Ok(assets)
}

fn clear_workflow_run_record(orch: &Orchestrator, run_id: &str) {
    let result = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let run_id = run_id.to_string();
        move || async move { crate::execution::jobs::delete_workflow_run_row(&db, &run_id).await }
    });
    if let Err(e) = result {
        log::warn!("Failed to clear workflow_run record for {run_id}: {e}");
    }
}

async fn run_job_id(
    run_db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
) -> Result<Option<String>, String> {
    run_db
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1",
            (run_id.to_string(),),
        )
        .await
        .map_err(|error| format!("failed to read the job of run {run_id}: {error}"))
}

fn workflow_output_written(orch: &Orchestrator, run_id: &str, output_name: &str) -> bool {
    let result = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        let output_name = output_name.to_string();
        move || async move {
            let run_db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            let Some(job_id) = run_job_id(&run_db, &run_id).await? else {
                return Ok(false);
            };
            let job_db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            let latest = job_db
                .query_opt_text(
                    "SELECT id FROM artifacts WHERE job_id = ?1 AND output_name = ?2 \
                     ORDER BY version DESC LIMIT 1",
                    (job_id, output_name),
                )
                .await
                .map_err(|error| error.to_string())?;
            Ok::<_, String>(latest.is_some())
        }
    });
    result.unwrap_or_else(|error| {
        log::warn!(
            "workflow run {run_id}: could not read whether its `{output_name}` artifact was written, so it reads as unwritten: {error}"
        );
        false
    })
}

async fn settle_script_exit(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<String>,
    output_name: String,
    exit: ScriptExit,
    stderr: Option<StderrTail>,
) {
    let (settling, run) = (orch.clone(), run_id.to_string());
    let settled = tokio::task::spawn_blocking(move || {
        finalize_workflow_run(
            &settling,
            &run,
            session_id.as_deref(),
            &output_name,
            exit,
            stderr,
        )
    })
    .await;
    if let Err(error) = settled {
        log::error!("Settling the exit of workflow run {run_id} failed: {error}");
    }
}

#[doc(hidden)]
pub fn finalize_workflow_run(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    output_name: &str,
    exit: ScriptExit,
    stderr: Option<StderrTail>,
) {
    let stop_requested = || orch.process_state.take_workflow_stop_requested(run_id);
    let completed = exit.succeeded() && workflow_output_written(orch, run_id, output_name);
    // WHY: A deliberate stop can look like a crash, and one can be requested during the wait below.
    let mut deliberate_stop = stop_requested();
    let mut left_for_startup = false;
    if !deliberate_stop && !completed {
        left_for_startup =
            crate::orchestrator::lifecycle::runner_is_stopping(orch, exit.a_stop_explains_it());
        deliberate_stop = stop_requested();
    }

    if deliberate_stop {
        // WHY: Either stop finalizer can win, so the exit observer also records the stop reason.
        let _ = crate::orchestrator::lifecycle::set_exit_reason(orch, run_id, "user_stop");
        crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Exited);
    } else if completed {
        clear_workflow_run_record(orch, run_id);
        crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Exited);
    } else {
        let summary = exit.summary();
        record_workflow_failure(orch, run_id, session_id, &summary, stderr);
        if left_for_startup {
            // WHY: Startup re-runs an interrupted workflow. A failed turn would answer the caller first.
            crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Crashed);
        } else {
            crate::orchestrator::lifecycle::fail_run(orch, run_id, &summary);
        }
    }

    if let Ok(mut processes) = orch.process_state.processes.lock() {
        processes.remove(run_id);
    }
}

pub(crate) fn record_workflow_failure(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    summary: &str,
    stderr: Option<StderrTail>,
) {
    let reason = stderr.map_or_else(|| summary.to_owned(), |tail| tail.reason(summary));
    // WHY: Finalization can resume a caller that needs the persisted failure.
    match crate::orchestrator::lifecycle::record_run_failure_if_active(orch, run_id, None, &reason)
    {
        Ok(true) => insert_error_event(orch, run_id, session_id, &reason),
        Ok(false) => {}
        Err(error) => {
            log::warn!("could not record workflow failure on {run_id}: {error}");
            insert_error_event(orch, run_id, session_id, &reason);
        }
    }
}

#[cfg(all(test, unix))]
mod launch_env_tests {
    use super::*;
    use cairn_common::auth::launch_canary;

    fn git(repo: &Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(repo)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }

    fn workflow_confines_here(test: &str) -> bool {
        let here = cairn_sandbox::nested_sandbox_here();
        if here.declines() {
            eprintln!("skipping {test}: {}", here.detail());
            cairn_common::skip_ledger::record_skip(test, "nested-sandbox-exec");
            return false;
        }
        if let Err(why) = cairn_sandbox::IsolatedChild::availability() {
            panic!("{test} needs a host that can confine a workflow runtime: {why}");
        }
        true
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_workflow_runtime_carries_no_callback_credential() {
        if !workflow_confines_here("a_workflow_runtime_carries_no_callback_credential") {
            return;
        }
        if !launch_canary::in_planted_child(
            module_path!(),
            "a_workflow_runtime_carries_no_callback_credential",
        ) {
            return;
        }
        let socket = crate::fleet::service_placement_testing::tests::name_callback_socket();
        let (orch, config) =
            crate::fleet::service_placement_testing::tests::attached_orchestrator().await;
        let repo = config.path().join("repository");
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["config", "user.email", "probe@example.com"]);
        git(&repo, &["config", "user.name", "Probe"]);
        std::fs::write(repo.join("README.md"), "probe\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-qm", "base"]);
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
        let repo_path = repo.to_string_lossy().into_owned();
        orch.db
            .local
            .execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES('p', 'default', 'Probe', 'probe', ?1, 1, 1)",
                cairn_db::turso::params![repo_path.as_str()],
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute_script(
                "INSERT INTO jobs(id, project_id, agent_config_id, status, created_at, updated_at)
                   VALUES('workflow-job','p','workflow','running',1,1);
                 INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
                   VALUES('workflow-probe','p','workflow-job','starting',1,1);",
            )
            .await
            .unwrap();
        let outside = config.path().join("outside-the-fence");
        let scratches = config.path().join("executor-home/tmp");
        let written = || {
            std::fs::read_dir(&scratches)
                .ok()?
                .flatten()
                .map(|scratch| scratch.path().join("workflow-env.json"))
                .find(|path| path.is_file())
        };
        let package = config.path().join("package");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(package.join("package.json"), "{}").unwrap();
        let script = package.join("main.ts");
        std::fs::write(
            &script,
            format!(
                // WHY: The test needs the capability to stay registered until inspection.
                "const fs = require('fs');\nconst observed = require('path').dirname(process.env.CAIRN_RUNTIME_ASSETS) + '/workflow-env.json';\ntry {{ fs.writeFileSync({outside:?}, ''); }} catch {{}}\nfs.writeFileSync(observed + '.part', JSON.stringify(process.env));\nfs.renameSync(observed + '.part', observed);\nwhile (!fs.existsSync(observed + '.release')) await Bun.sleep(100);\nconsole.error('discard this prefix');\nfor (let i = 0; i < 110; i++) console.error('earlier diagnostic ' + i);\nconsole.error('Error: input manifest is missing');\nconsole.error('Authorization: Bearer planted-canary-0123456789');\nprocess.exit(1);\n",
                outside = outside.display().to_string(),
            ),
        )
        .unwrap();
        spawn_workflow_process(
            &orch,
            WorkflowSpawnParams {
                run_id: "workflow-probe".into(),
                workflow_id: "probe".into(),
                project_id: "p".into(),
                repository_path: repo,
                anchor_branch: "main".into(),
                branch_mode: "inherit".into(),
                package_path: package,
                script_path: script,
                args_json: "{}".into(),
                turn_id: "unused-turn".into(),
                session_id: None,
                output_name: "return".into(),
                replace_existing: false,
            },
        )
        .await
        .expect("the workflow starts");
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        let observed = loop {
            if let Some(observed) = written() {
                break observed;
            }
            if std::time::Instant::now() >= deadline {
                let run = orch
                    .db
                    .local
                    .read(|conn| {
                        Box::pin(async move {
                            let mut rows = conn
                                .query(
                                    "SELECT COALESCE(r.status, '') || ' ' || COALESCE(r.error_message, '') || ' ' ||
                                            COALESCE((SELECT group_concat(data, ' | ') FROM events WHERE run_id = r.id), '')
                                     FROM runs r WHERE r.id = 'workflow-probe'",
                                    (),
                                )
                                .await?;
                            Ok(match rows.next().await? {
                                Some(row) => row.get::<String>(0)?,
                                None => String::new(),
                            })
                        })
                    })
                    .await;
                panic!("the workflow never wrote its environment; its run: {run:?}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        // WHY: the macOS fence grants the account's temp directory, which can hold this fixture.
        if cfg!(target_os = "linux") {
            assert!(!outside.exists(), "the workflow wrote outside its fence");
        }
        let env = std::fs::read_to_string(&observed).unwrap();
        let leaks = launch_canary::leaks(&env, &[]);
        std::fs::write(format!("{}.release", observed.display()), "").unwrap();
        assert!(
            leaks.is_empty(),
            "a workflow runtime's launch environment carries a credential: {leaks:?}\n{env}"
        );
        launch_canary::assert_names_socket("a workflow runtime", &env, &socket);

        let db = &orch.db.local;
        let reason = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(reason) = db.query_opt_text(
                    "SELECT error_message FROM runs WHERE id = 'workflow-probe' AND status = 'crashed'",
                    (),
                ).await.unwrap() {
                    break reason;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("the script fails the run");
        assert!(
            reason.starts_with(
                "Workflow script exited with code 1.\n\nlast 100 lines of stderr (truncated):\n"
            ),
            "{reason}"
        );
        assert!(
            reason.contains("Error: input manifest is missing"),
            "{reason}"
        );
        assert!(!reason.contains("discard this prefix"), "{reason}");
        assert!(!reason.contains("planted-canary-0123456789"), "{reason}");
        let event = db.query_opt_text(
            "SELECT data FROM events WHERE run_id = 'workflow-probe' AND event_type = 'system:error'",
            (),
        ).await.unwrap().expect("the failure event");
        let event: serde_json::Value = serde_json::from_str(&event).unwrap();
        assert_eq!(event["content"].as_str(), Some(reason.as_str()));
    }
}
