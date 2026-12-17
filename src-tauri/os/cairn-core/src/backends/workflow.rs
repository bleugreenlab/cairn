//! Workflow process supervision (CAIRN-2487).
//!
//! A workflow node's process is a plain `bun <script>` subprocess, NOT an agent
//! CLI. Unlike the claude/codex/openrouter backends it implements no protocol
//! and streams no events: the script talks to Cairn exclusively through the MCP
//! callback the `@cairn/sdk` speaks (the same `read`/`write`/`run` verbs every
//! agent uses) — `agent()` calls, phase/log, and the final output artifact all
//! travel that one channel. So this module is pure supervision: inject the
//! callback env, register the process for restart-recovery/GC, forward stderr to
//! the log for crash diagnostics, and finalize on the real process exit code.
//!
//! Finalize mapping (the run's turn was started at spawn):
//! - a deliberate user stop (marker set) -> Exited with `exit_reason=user_stop`
//!   (reads as Stopped), record KEPT for Restart (CAIRN-2516).
//! - exit 0 with the output artifact stored for the run's job -> Exited
//!   (turn Complete, job Complete, the suspended caller resumes with the
//!   artifact); the ONLY outcome that drops the re-dispatch record.
//! - exit 0 WITHOUT the output artifact -> Failed (ran to completion but never
//!   satisfied its output contract), record KEPT so Restart can retry.
//! - non-zero exit -> Failed (a script throw), record KEPT so Restart can retry.
//! - indeterminate exit (no code) -> Crashed (resumable), record KEPT for the
//!   startup re-dispatch sweep.
//!
//! Every non-success outcome keeps the record; the startup sweep skips any
//! terminal-status run, so a kept record is re-run only by an explicit Restart
//! (which resets the run to `starting`), never on boot.
//!
//! `start_workflow_run` and startup recovery both drive the spawn helper, making
//! this module the canonical process-supervision path for workflow runs.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::run_state::{resolve_run_db, transition_run_to_live};
use crate::models::RunStatus;
use crate::orchestrator::session::insert_error_event;
use crate::orchestrator::Orchestrator;
use cairn_common::wire_vocabulary::ResidentRuntimeAsset;

const WORKFLOW_BACKEND_NAME: &str = "Workflow";
const STDERR_BYTES: usize = 8 * 1024;
const STDERR_LINES: usize = 100;

#[derive(Default)]
struct StderrTail {
    scrubber: crate::security::StreamingScrubber,
    bytes: Vec<u8>,
    cut: bool,
}

impl StderrTail {
    fn push(&mut self, bytes: &[u8]) {
        // Scrub the stream before eviction so a registered credential cannot
        // straddle a transport chunk or the retained suffix's left edge.
        let safe = self.scrubber.push(bytes);
        self.retain(&safe);
    }

    fn retain(&mut self, bytes: &[u8]) {
        let skip = bytes.len().saturating_sub(STDERR_BYTES);
        let bytes = &bytes[skip..];
        let evict = (self.bytes.len() + bytes.len()).saturating_sub(STDERR_BYTES);
        self.cut |= skip > 0 || evict > 0;
        self.bytes.drain(..evict);
        self.bytes.extend_from_slice(bytes);
    }

    fn reason(mut self, summary: &str) -> String {
        let rest = self.scrubber.flush();
        self.retain(&rest);
        let decoded = String::from_utf8_lossy(&self.bytes);
        let safe = sanitize_workflow_diagnostic(&decoded);
        let mut start = safe.len().saturating_sub(STDERR_BYTES);
        while !safe.is_char_boundary(start) {
            start += 1;
        }
        // split_inclusive counts an unterminated last line, but not a phantom
        // empty line after the final newline.
        let extra_lines = safe
            .split_inclusive('\n')
            .count()
            .saturating_sub(STDERR_LINES);
        let line_start = safe
            .split_inclusive('\n')
            .take(extra_lines)
            .map(str::len)
            .sum();
        start = start.max(line_start);
        let tail = safe[start..].trim_end();
        if tail.is_empty() {
            return summary.to_owned();
        }
        let label = if self.cut || start > 0 {
            format!("last {} lines of stderr (truncated)", tail.lines().count())
        } else {
            "stderr".to_string()
        };
        format!("{summary}\n\n{label}:\n{tail}")
    }
}

/// Preserve stack-trace line breaks but remove terminal control sequences from
/// the diagnostic, and apply the shared credential-shaped redaction as well.
pub(crate) fn sanitize_workflow_diagnostic(text: &str) -> String {
    use cairn_common::security::sanitize::{RedactionPolicy, Sanitizer};
    let policy = RedactionPolicy::default();
    let mut scrubber = Sanitizer::structural(&policy);
    let safe = scrubber.text(text);
    let mut escaped = String::with_capacity(safe.len());
    for ch in safe.chars() {
        if ch.is_control() && ch != '\n' && ch != '\t' {
            escaped.extend(ch.escape_debug());
        } else {
            escaped.push(ch);
        }
    }
    escaped
}

#[derive(Default)]
struct WorkflowProcessEvents {
    confirmed_generation: Option<u64>,
    observed_generation: u64,
    early_exit: Option<(Option<i32>, bool)>,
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

/// Parameters required to dispatch a workflow into an executor lease.
pub struct WorkflowSpawnParams {
    pub run_id: String,
    /// What this workflow is invoked as. It is what a surface showing the
    /// running runtime calls it, so the row names the workflow rather than the
    /// directory its package happens to sit in.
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
    /// Re-dispatch replaces a resident runtime that may have survived its host.
    pub replace_existing: bool,
}

pub async fn spawn_workflow_process(
    orch: &Orchestrator,
    params: WorkflowSpawnParams,
) -> Result<(), String> {
    use cairn_common::executor_protocol::*;
    use cairn_common::wire_vocabulary::CellPriority;
    use std::sync::atomic::{AtomicBool, Ordering};

    let run_db = resolve_run_db(WORKFLOW_BACKEND_NAME, orch, &params.run_id)?;
    // Until its lease binds, the run has a row and no process, and residency
    // acquisition alone can take minutes on a cold machine. The launch claim is
    // what tells the stale-run reaper, and a concurrent resume of the job, that
    // a launch is in flight. Every early return below drops it.
    let launch_claim = match run_job_id(&run_db, &params.run_id).await? {
        Some(job_id) => {
            let launch_lock = orch.job_launch_lock(&job_id);
            let _launch_guard = launch_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            Some(orch.claim_job_launch(&job_id, &params.run_id))
        }
        None => None,
    };
    let output_name = params.output_name.clone();
    let tip = crate::fleet::residency::resolve_logical_commit(
        orch,
        &params.repository_path,
        &params.anchor_branch,
    )
    .await?;
    let fence = crate::fleet::residency::acquire(
        orch,
        ResidencyAcquireRequest {
            holder: ResidencyHolder::Workflow {
                run_id: params.run_id.clone(),
            },
            owner_ref: None,
            selector: None,
            executor: None,
            repository: RepositoryLocator::ColocatedPath {
                project_id: params.project_id.clone(),
                repository_id: params.project_id.clone(),
                absolute_path: params.repository_path.to_string_lossy().into_owned(),
            },
            initial_base_commit: tip.clone(),
            // What the checkout costs while nothing runs in it. The runtime's
            // concurrency unit is declared on the process that does the work.
            footprint: ResidencyFootprint {
                memory_bytes: 256 * 1024 * 1024,
                disk_growth_bytes: 1024 * 1024 * 1024,
            },
            death_policy: OwnerDeathPolicy {
                heartbeat_timeout_ms: 30_000,
                reclaim_grace_ms: 10_000,
            },
            priority: CellPriority::AgentInteractive,
            // A workflow run has no bound of its own on waiting for room, only
            // the machine-wide default. Its checkout is large and cold
            // provisioning is slow, so a tight number here refuses runs on a
            // machine that was working correctly the whole time.
            wait_horizon_unix_ms: crate::fleet::default_wait_horizon_unix_ms(
                &crate::config::settings::load_fleet(&orch.config_dir),
            ),
            waiting_since_unix_ms: crate::fleet::unix_time_ms(),
        },
    )
    .await
    .map_err(|refusal| refusal.diagnostic)?;
    // Reacquiring a holder preserves its processes. A host restart must run
    // the current package, not leave an old runtime waiting on an old question.
    // Stop before subscribing so its exit cannot finalize the replacement run.
    if params.replace_existing {
        if let Err(error) = crate::fleet::residency::stop(orch, &fence, &params.run_id).await {
            let _ = crate::fleet::residency::release(orch, &fence).await;
            return Err(error);
        }
    }
    if let Err(error) = crate::fleet::residency::refresh(orch, &fence, &tip).await {
        let _ = crate::fleet::residency::release(orch, &fence).await;
        return Err(error);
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
    // The subscription must outlive this function, until the runtime exits, so
    // a started run parks it here and whichever side finalizes the run drops it.
    let subscription_slot = Arc::new(Mutex::new(
        None::<crate::fleet::ResidentProcessSubscription>,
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
                        executor_lost,
                        ..
                    },
            } => {
                if pending.confirmed_generation.is_none() {
                    pending.early_exit = Some((exit_code, executor_lost));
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
                    finalize_workflow_run(
                        &orch,
                        &run_id,
                        session_id.as_deref(),
                        &output_name,
                        if executor_lost { None } else { exit_code },
                        stderr,
                    );
                    // Only once the row is terminal: until then the lease is
                    // what keeps the stale-run reaper from settling the run as
                    // crashed, a status finalize would then refuse to correct.
                    orch.process_state.clear_workflow_lease(&run_id);
                    let _ = crate::fleet::residency::release(&orch, &fence).await;
                });
            }
            _ => {}
        }
    });
    let loader = format!(
        "await import(process.env.CAIRN_RUNTIME_ASSETS + \"/workflow/{}\")",
        entry.replace('"', "\\\"")
    );
    // A workflow runtime is an agent process like any other, so its fence
    // profile follows the run's fence dial and nothing else. Declaring
    // `Confined` outright would confine a `fence: allow` workflow the moment the
    // resident-process seam starts honoring the declaration. Unfenced, it still
    // carries the operator credential boundary.
    let sandbox_mode =
        match crate::authorization::fence::resolve_fence_policy(orch, Some(&params.run_id)).await {
            Some(fence) if cairn_core_base::services::sandbox::sandbox_applies(fence) => {
                ProcessSandboxMode::Confined
            }
            _ => ProcessSandboxMode::CredentialFloor,
        };
    // The runtime starts wherever acquisition put its environment, which need
    // not be this runner's machine.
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
            crate::fleet::residency::rollback(orch, &fence, &params.run_id).await;
            return Err(format!("failed to start workflow process: {error}"));
        }
    };
    let result = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: params.run_id.clone(),
                kind: ResidentProcessKind::WorkflowRuntime {
                    workflow: params.workflow_id.clone(),
                },
                // The runtime is the thing that works, so it is the thing that
                // is charged.
                reservation: Some(ResourceReservation {
                    stated: None,
                    memory_bytes: 0,
                    disk_growth_bytes: 0,
                    concurrency_units: 1,
                    source: ResourceReservationSource::Declared,
                    measured_peak_bytes: None,
                    test_phase: None,
                    admission: Default::default(),
                }),
                process: Box::new(ResidentProcessSpec {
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
                    // `CAIRN_HOME` is the executor's own, layered beneath this.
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
        crate::fleet::residency::rollback(orch, &fence, &params.run_id).await;
        return Err(format!("failed to start workflow process: {result:?}"));
    };
    let Some(process_generation) = cell
        .occupancy
        .processes
        .get(&params.run_id)
        .map(|p| p.generation)
    else {
        crate::fleet::residency::rollback(orch, &fence, &params.run_id).await;
        return Err("workflow start returned no process generation".to_string());
    };
    orch.process_state
        .bind_workflow_lease(params.run_id.clone(), fence.clone());
    // The bound lease now answers for the run's process.
    drop(launch_claim);
    let _ = transition_run_to_live(WORKFLOW_BACKEND_NAME, orch, &run_db, &params.run_id);
    let _ = crate::execution::jobs::start_turn(orch, &params.turn_id, &params.run_id);
    // A short-lived script can emit stderr and exit before StartProcess
    // returns. Claim that exit under the same lock that accepts new events,
    // after the run and turn have been bound and made live.
    let early_exit = {
        let mut pending = process_events.lock().unwrap();
        pending.confirmed_generation = Some(process_generation);
        pending.accepts(process_generation);
        pending.early_exit.take().map(|(code, lost)| {
            finished.store(true, Ordering::Release);
            (code, lost, pending.stderr.take())
        })
    };
    if let Some((exit_code, executor_lost, stderr)) = early_exit {
        finalize_workflow_run(
            orch,
            &params.run_id,
            params.session_id.as_deref(),
            &output_name,
            if executor_lost { None } else { exit_code },
            stderr,
        );
        orch.process_state.clear_workflow_lease(&params.run_id);
        let _ = crate::fleet::residency::release(orch, &fence).await;
        return Ok(());
    }
    *subscription_slot.lock().unwrap() = Some(subscription);
    // An exit that finalized the run before the slot was filled found it empty.
    if finished.load(Ordering::Acquire) {
        drop(subscription_slot.lock().unwrap().take());
    }
    let renew_orch = orch.clone();
    cairn_common::task::spawn(async move {
        while !finished.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_secs(10)).await;
            if finished.load(Ordering::Acquire)
                || crate::fleet::residency::renew(&renew_orch, &fence)
                    .await
                    .is_err()
            {
                break;
            }
        }
    });
    Ok(())
}

/// The workflow runtime's environment, routed through the resident relay of the
/// machine `placed` names.
///
/// The runtime talks to Cairn only through its callback, so where that callback
/// goes is the whole question. Wherever it runs, this runner's own colocated
/// executor included, it calls its executor's relay with a capability minted
/// for this one process, speaking for `run_id`, the way a terminal or REPL
/// does. Neither the machine secret, which speaks for no run, nor the loopback
/// goes in its environment. `CAIRN_HOME` is the executor's own, layered beneath
/// this.
pub(crate) fn workflow_runtime_env(
    orch: &Orchestrator,
    holder: &cairn_common::executor_protocol::ResidencyHolder,
    placed: Option<&str>,
    run_id: &str,
    args_json: String,
    output_name: String,
) -> Result<crate::fleet::residency::RoutedResidentEnv, String> {
    crate::fleet::residency::route_resident_callbacks_on(
        orch,
        placed,
        holder,
        run_id,
        crate::fleet::resident_relay::RegisteredAuthority::Run {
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

/// Drop a workflow run's durable spawn record (private, runner-transient) once
/// it reaches a non-recoverable terminal outcome, so startup re-dispatch never
/// re-runs a finished or deterministically-failed workflow. Best-effort.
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

/// The job a run belongs to, read from the run's owning database. `None` for a
/// run with no job.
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

/// Whether the run's job has stored its declared output artifact.
///
/// Read from the job's owning database, where the artifact write landed, so the
/// answer is the durable record rather than any in-memory trace of the write: a
/// workflow runtime holds no agent handle for a write to mark. An unreadable
/// database reads as not written, which fails the run (Restart can retry it)
/// rather than completing one whose output nobody can see.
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

/// Map the process exit to a run outcome and finalize (resuming the suspended
/// caller), then deregister the process.
///
/// Record lifecycle (CAIRN-2516): the `workflow_run` re-dispatch record is
/// dropped ONLY on a clean success (a completed workflow is not restartable).
/// Every other terminal outcome — a deliberate stop, a script failure, or a
/// crash — KEEPS the record so an explicit user Restart can re-dispatch the run
/// and replay its journal. This does not reintroduce a startup boot-loop: the
/// startup sweep skips any terminal-status run, so a kept record is re-run only
/// by an explicit Restart (which resets the run to `starting`), never on boot.
fn finalize_workflow_run(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    output_name: &str,
    exit_code: Option<i32>,
    stderr: Option<StderrTail>,
) {
    // Check-and-clear the deliberate-stop marker first: a workflow Stop hard-kills
    // the (stdin-less) process, so its exit is indeterminate and would otherwise
    // read as a crash — which startup re-dispatch resurrects. This is the trap the
    // whole issue turns on.
    let deliberate_stop = orch.process_state.take_workflow_stop_requested(run_id);
    let artifact_written = workflow_output_written(orch, run_id, output_name);

    if deliberate_stop {
        // Terminal + non-crashed (reads as Stopped via `exit_reason`), record
        // KEPT so Restart can re-dispatch it. Fail-closed: this runs only after
        // the supervisor observes the process gone (the kill path escalates
        // SIGTERM->SIGKILL), so there is no window where the UI reads Stopped
        // while a zombie keeps spawning calls. The kill path also set
        // `exit_reason`; set it here too so the outcome is correct regardless of
        // which finalizer wins the status race.
        let _ = crate::orchestrator::lifecycle::set_exit_reason(orch, run_id, "user_stop");
        crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Exited);
    } else {
        match exit_code {
            Some(0) if artifact_written => {
                // Clean completion: drop the re-dispatch record so a later restart
                // does not re-run a finished workflow (CAIRN-2498).
                clear_workflow_run_record(orch, run_id);
                crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Exited);
            }
            Some(0) => {
                // Ran to completion but never satisfied its output contract. KEEP
                // the record (CAIRN-2516): a transient failure can be Restarted to
                // replay its journal from the completed prefix; the sweep still
                // skips it (terminal), so this is not a boot-loop.
                let summary = "Workflow script exited 0 without writing its output artifact.";
                record_workflow_failure(orch, run_id, session_id, summary, stderr);
                crate::orchestrator::lifecycle::fail_run(orch, run_id, summary);
            }
            Some(code) => {
                // A script throw. KEEP the record so a Restart can re-run it after
                // the underlying bug is fixed (CAIRN-2516); the sweep skips a
                // terminal `failed` run, so it never auto-re-dispatches.
                let summary = format!("Workflow script exited with code {code}.");
                record_workflow_failure(orch, run_id, session_id, &summary, stderr);
                crate::orchestrator::lifecycle::fail_run(orch, run_id, &summary);
            }
            None => {
                // Indeterminate exit (a genuine crash, not a deliberate stop):
                // finalize Crashed, leaving the run resumable. The record is KEPT
                // so startup re-dispatch re-spawns this run_id and its journal
                // replays the calls already completed (CAIRN-2498).
                record_workflow_failure(
                    orch,
                    run_id,
                    session_id,
                    "Workflow script exited without an exit code.",
                    stderr,
                );
                crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Crashed);
            }
        }
    }

    if let Ok(mut processes) = orch.process_state.processes.lock() {
        processes.remove(run_id);
    }
}

fn record_workflow_failure(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    summary: &str,
    stderr: Option<StderrTail>,
) {
    let reason = stderr.map_or_else(|| summary.to_owned(), |tail| tail.reason(summary));
    // Persist before finalizing: finalization can resume a waiting caller.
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

/// A workflow run's success is the stored artifact, not any in-memory mark of
/// its write: the runtime holds no agent handle for a write to arm, which made
/// every workflow that exited 0 read as having written nothing (CAIRN-5367).
#[cfg(test)]
mod finalize_tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};

    async fn orchestrator() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(
                tempfile::tempdir().unwrap().keep().join("finalize.db"),
            )
            .await
            .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(local.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        (orch, local)
    }

    /// A live workflow run mid-turn, with its re-dispatch record.
    async fn seed_live_workflow(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i','p',4,'T','active',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e','recipe','i','p','running',1,1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at)
               VALUES ('j-wf','e','i','p','running','flow','Flow','workflow',1,1);
             INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess','j-wf',1,1);
             UPDATE jobs SET current_session_id = 'sess' WHERE id = 'j-wf';
             INSERT INTO runs (id, job_id, issue_id, project_id, session_id, status, created_at, started_at, updated_at)
               VALUES ('wf-run','j-wf','i','p','sess','live',1,1,1);
             INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES ('t-run','sess','wf-run','j-wf',1,'running','initial',1,1,1);
             UPDATE jobs SET current_turn_id = 't-run' WHERE id = 'j-wf';
             INSERT INTO workflow_run (run_id, job_id, session_id, workflow_id, project_id, execution_id,
                                       anchor_branch, branch_mode, package_path, script_path, args_json,
                                       output_name, node_path, created_at)
               VALUES ('wf-run','j-wf','sess','fan-out','p','e','main','none','/wf','/wf/main.ts','{}',
                       'return',NULL,1);",
        )
        .await
        .unwrap();
    }

    async fn text(db: &LocalDb, sql: &str) -> Option<String> {
        db.query_opt_text(sql, ()).await.unwrap()
    }

    async fn record_count(db: &LocalDb) -> Option<i64> {
        db.query_opt_i64(
            "SELECT COUNT(*) FROM workflow_run WHERE run_id = 'wf-run'",
            (),
        )
        .await
        .unwrap()
    }

    #[test]
    fn stderr_tail_caps_bytes_even_without_newlines() {
        let mut tail = StderrTail::default();
        tail.push(b"discard this prefix");
        tail.push(&vec![b'x'; 2 * STDERR_BYTES]);
        tail.push(b" final error");
        let reason = tail.reason("Failed.");
        let (head, body) = reason.split_once(":\n").unwrap();
        assert!(head.ends_with("last 1 lines of stderr (truncated)"));
        assert_eq!(body.len(), STDERR_BYTES);
        assert!(body.ends_with(" final error"));
        assert!(!body.contains("discard this prefix"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_clean_exit_with_its_artifact_stored_completes_the_run() {
        let (orch, db) = orchestrator().await;
        seed_live_workflow(&db).await;
        // Another name's artifact is not this run's output.
        db.execute_script(
            "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at)
               VALUES ('a-scratch','j-wf','scratch','{}',1,'scratch',1,1),
                      ('a-return','j-wf','return','{\"content\":\"done\"}',1,'return',1,1);",
        )
        .await
        .unwrap();

        finalize_workflow_run(&orch, "wf-run", Some("sess"), "return", Some(0), None);

        assert_eq!(
            text(&db, "SELECT status FROM runs WHERE id = 'wf-run'")
                .await
                .as_deref(),
            Some("exited")
        );
        assert_eq!(
            record_count(&db).await,
            Some(0),
            "a completed workflow is not restartable"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_clean_exit_without_its_artifact_fails_the_run() {
        let (orch, db) = orchestrator().await;
        seed_live_workflow(&db).await;
        db.execute_script(
            "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at)
               VALUES ('a-scratch','j-wf','scratch','{}',1,'scratch',1,1);",
        )
        .await
        .unwrap();

        finalize_workflow_run(&orch, "wf-run", Some("sess"), "return", Some(0), None);

        // `fail_run` settles the run row `crashed` and fails its turn
        // terminally, which is what the job and the suspended caller derive
        // the failure from.
        assert_eq!(
            text(&db, "SELECT state FROM turns WHERE id = 't-run'")
                .await
                .as_deref(),
            Some("failed")
        );
        assert_eq!(
            text(&db, "SELECT status FROM runs WHERE id = 'wf-run'")
                .await
                .as_deref(),
            Some("crashed")
        );
        assert_eq!(record_count(&db).await, Some(1), "Restart can retry it");
    }
}

/// No callback credential reaches a workflow runtime's launch environment on
/// macOS and Linux (tenet #1381): its capability is held by the executor that
/// relays it, the colocated machine included. A canary for every credential is
/// planted in this process's own environment, which the colocated executor's
/// children inherit.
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

    /// Whether this host can confine the runtime, which starts under the
    /// credential floor's profile. A process that cannot nest a Seatbelt
    /// profile is the declared `nested-sandbox-exec` gap, recorded as a skip;
    /// any other host that cannot confine fails the test.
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
        let socket = crate::fleet::service_placement::tests::name_callback_socket();
        let (orch, config) = crate::fleet::service_placement::tests::attached_orchestrator().await;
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
            .execute(
                "INSERT INTO runs(id, project_id, status, created_at, updated_at)
                 VALUES('workflow-probe','p','starting',1,1)",
                (),
            )
            .await
            .unwrap();
        let observed = config.path().join("workflow-env.json");
        let package = config.path().join("package");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(package.join("package.json"), "{}").unwrap();
        let script = package.join("main.ts");
        std::fs::write(
            &script,
            format!(
                // Held until the test has read it, so its capability is
                // still registered while it is searched for.
                "const fs = require('fs');\nawait Bun.write({part:?}, JSON.stringify(process.env));\nfs.renameSync({part:?}, {path:?});\nwhile (!fs.existsSync({release:?})) await Bun.sleep(100);\nconsole.error('discard this prefix');\nfor (let i = 0; i < 110; i++) console.error('earlier diagnostic ' + i);\nconsole.error('Error: input manifest is missing');\nconsole.error('Authorization: Bearer planted-canary-0123456789');\nprocess.exit(1);\n",
                part = format!("{}.part", observed.display()),
                path = observed.display().to_string(),
                release = format!("{}.release", observed.display()),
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
        while !observed.is_file() {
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
