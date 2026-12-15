//! Stateful REPL host.
//!
//! A REPL is a persistent interpreter subprocess (an "eval-server") that reads
//! JSON-lines requests on stdin and writes JSON-lines responses on stdout,
//! holding a live namespace across `run` calls.
//!
//! Two halves are deliberately kept apart. The **namespace** is a live interpreter
//! heap owned by the child process and tracked in an in-memory, node-scoped
//! registry on the orchestrator (`execution::repl::state::ReplState`, mirroring
//! `pty_state`) — there is
//! no persisting a heap. The **logical REPL** is a durable `job_repls` row with a
//! lifecycle, a language, a dependency set, and a transcript (see [`store`]), so a
//! REPL that dies stays visible with its fate recorded, and creating it again
//! starts the next generation continuing the same transcript.
//!
//! Lifetime = job/worktree lifetime: the always-on orchestrator owns the child, so
//! a REPL survives intra-execution turn suspends (the whole point — state
//! persisting across `run` calls that span turns) and is killed at node/worktree
//! teardown (the hard guarantee against orphans). No interpreter survives a host
//! restart, so the startup reap ([`store::reap_orphans`]) *marks* every stale
//! `running` row exited rather than reconciling it the way terminal recovery does:
//! a recovered REPL process would have an empty namespace and is worth nothing.

pub mod send;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use serde::Serialize;

use crate::repl::send::create_hint;
use cairn_common::executor_protocol::{
    ExecutorSelector, ProcessSandboxMode, ResidencyFence, ResidencyHolder, ResidencyOperation,
    ResidencyResult, ResidentProcessCwdRoot, ResidentProcessEvent, ResidentProcessEventKind,
    ResidentProcessIoMode, ResidentProcessKind, ResidentProcessSpec, ResidentProcessStatus,
    ResidentProcessStream, ResidentStreamFraming,
};
use cairn_common::wire_vocabulary::ResidentRuntimeAsset;
use cairn_core::internal::callback::repl_lang::ReplLang;
use cairn_core::internal::callback::run_context::RunContext;
use cairn_core::internal::execution::repl::state::{ReplDeath, ReplSession};
use cairn_core::internal::execution::repl::store::{self, ReplExitReason, ReplRowStatus};
use cairn_core::internal::execution::repl::ReplExchangeStatus;
use cairn_core::internal::orchestrator::Orchestrator;

/// Maximum JSONL frame retained before treating the eval server as desynchronized.
const FRAME_CAP: usize = 1024 * 1024;

/// The embedded python eval-server, materialized to the job scratch dir at REPL
/// creation and run as a script argument (stdin is reserved for the request
/// protocol, so the server cannot also arrive on stdin).
const PYTHON_EVAL_SERVER: &str = include_str!("eval_server.py");

/// The embedded typescript eval-server, run by `bun` with the same agent
/// PATH/env/sandbox as an inline typescript `run` item.
const TYPESCRIPT_EVAL_SERVER: &str = include_str!("eval_server.ts");

/// Listing view of one REPL, for facet projection and the tab header. Durable
/// fields come from the `job_repls` row (so an exited REPL still lists, with its
/// fate); `alive`/`busy` come from the live registry. Carries no exchange history
/// (that comes from `get_repl_history`).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplInfo {
    pub job_id: String,
    pub slug: String,
    pub interpreter: String,
    /// Epoch milliseconds when the REPL was first created (not this generation).
    pub created_at: i64,
    /// Which interpreter incarnation is current; a resume bumps it.
    pub generation: i64,
    /// `running` | `exited`.
    pub status: String,
    /// Why the process is gone, when it is.
    pub exit_reason: Option<String>,
    /// The newest exchange's status, which is what colors the facet icon.
    pub last_status: Option<ReplExchangeStatus>,
    pub alive: bool,
    /// A send is currently in flight on this session's `send_lock`.
    pub busy: bool,
}

/// The sandbox a REPL's interpreter spawns under, in the two values the resident
/// spec carries: the mode it declares, and the policy computed host-side when one
/// applies.
///
/// Two things decide it, and they are separate questions. **Which checkout** the
/// interpreter runs in follows the owner's branch: a REPL on a branch runs in the
/// job's execution home, the agent's own writable checkout however little it looks
/// like one on disk, while a branchless one runs in the project's live checkout,
/// somebody else's working tree. The policy is built against that checkout rather
/// than against the controller's scratch directory, so the read-only shape can
/// drop any session grant that would otherwise reopen the live tree.
///
/// **Whether anything is enforced** follows the owner's fence, exactly as a
/// terminal's does — and the fence belongs to the REPL's *owner*, not to whoever
/// asked for it. A UI create carries no run context at all, so deriving the
/// identity from the caller answered "nobody's agent operation", built no policy,
/// and spawned the interpreter unconfined. Resolving the owner's own run here is
/// what a terminal already does from its job row (`resolve_terminal_resource_target`
/// reads the latest run alongside the branch), so a REPL and the terminal beside
/// it in one cell are confined alike however each was opened.
pub async fn repl_sandbox(
    orch: &Orchestrator,
    job_id: &str,
    project_id: &str,
    scratch_cwd: &str,
    repo_path: &str,
    managed_branch: Option<&str>,
    run_context: Option<&RunContext>,
) -> (
    ProcessSandboxMode,
    Option<cairn_core::internal::services::sandbox::SandboxPolicy>,
) {
    let (checkout_kind, policy_checkout) = match managed_branch {
        Some(_) => (
            cairn_core::internal::runs::batches::sandbox_policy::RunCheckout::AgentOwned,
            scratch_cwd,
        ),
        None => (
            cairn_core::internal::runs::batches::sandbox_policy::RunCheckout::ProjectLive,
            repo_path,
        ),
    };
    let fence_run_id = match run_context {
        Some(ctx) => Some(ctx.run_id.clone()),
        None => {
            cairn_core::internal::jobs::queries::latest_run_id_for_job(&orch.db.local, job_id).await
        }
    };
    let confinement =
        cairn_core::internal::runs::batches::sandbox_policy::resolve_resident_run_confinement(
            orch,
            policy_checkout,
            checkout_kind,
            fence_run_id.as_deref(),
            Some(project_id),
            None,
        )
        .await;
    // No policy means the owner's fence resolved to `allow`, or resolved to
    // nothing at all: a spawn with no fence profile, declared as the credential
    // floor rather than dressed up in a mode the executor would then have to
    // invent a policy for.
    let mode = confinement.sandbox_mode(checkout_kind);
    let policy = confinement.fenced().map(|(policy, _)| policy.clone());
    (mode, policy)
}

/// The process a REPL session asks its executor to start: the interpreter and
/// its argv, the eval-server it loads, the SDK it may import, its sandbox, and
/// its environment.
///
/// Composed apart from residency so that the specification which crosses to the
/// executor is something a caller can hold and inspect; [`spawn_session`] only
/// places it.
#[allow(clippy::too_many_arguments)]
pub async fn process_spec(
    orch: &Orchestrator,
    job_id: &str,
    project_id: &str,
    cwd: &str,
    repo_path: &str,
    managed_branch: Option<&str>,
    run_context: Option<&RunContext>,
    interpreter: ReplLang,
    deps: &[String],
) -> Result<ResidentProcessSpec, String> {
    let (asset, body) = match interpreter {
        ReplLang::Python => ("repl/eval_server.py", PYTHON_EVAL_SERVER),
        ReplLang::Typescript => ("repl/eval_server.ts", TYPESCRIPT_EVAL_SERVER),
    };
    let (program, args): (String, Vec<String>) = match interpreter {
        ReplLang::Python if !deps.is_empty() => {
            let mut args = vec!["run".into()];
            for dep in deps {
                args.extend(["--with".into(), dep.clone()]);
            }
            args.extend([
                "python3".into(),
                "-c".into(),
                "import os; exec(compile(open(os.path.join(os.environ['CAIRN_RUNTIME_ASSETS'], 'repl/eval_server.py'), encoding='utf-8').read(), 'eval_server.py', 'exec'))".into(),
            ]);
            ("uv".into(), args)
        }
        ReplLang::Python => {
            (
                "python3".into(),
                vec![
                    "-c".into(),
                    "import os; exec(compile(open(os.path.join(os.environ['CAIRN_RUNTIME_ASSETS'], 'repl/eval_server.py'), encoding='utf-8').read(), 'eval_server.py', 'exec'))".into(),
                ],
            )
        }
        ReplLang::Typescript => {
            if !deps.is_empty() {
                return Err("REPL deps are python-only".into());
            }
            (
                "bun".into(),
                vec![
                    "-e".into(),
                    "await import(process.env.CAIRN_RUNTIME_ASSETS + '/repl/eval_server.ts')"
                        .into(),
                ],
            )
        }
    };
    // A TypeScript REPL resolves `@cairn/sdk` exactly as an inline TypeScript run
    // item does: the runner ships the version-matched package and the cell
    // installs it above the checkout. A runner that cannot produce its own SDK
    // says so here, rather than letting bun report a missing project dependency
    // and sending the reader to look for a mistake in their own project.
    let runtime_packages = match interpreter {
        ReplLang::Typescript => cairn_core::runtime::sdk_packages()
            .map_err(|error| format!("Cairn cannot provide @cairn/sdk to this REPL: {error}"))?,
        ReplLang::Python => Vec::new(),
    };
    let (sandbox_mode, policy) = repl_sandbox(
        orch,
        job_id,
        project_id,
        cwd,
        repo_path,
        managed_branch,
        run_context,
    )
    .await;
    let sandbox_policy = policy
        .as_ref()
        .map(cairn_core::internal::runs::batches::sandbox_policy::resident_sandbox_policy);
    let home_uri = match run_context {
        Some(ctx) => {
            cairn_core::internal::runs::batches::process_env::job_home_uri(
                orch,
                &ctx.run_id,
                &ctx.job_id,
            )
            .await
        }
        None => None,
    };
    let env = repl_process_env(
        run_context.map(|ctx| ctx.run_id.as_str()),
        home_uri.as_deref(),
        managed_branch,
    );
    // A REPL makes its node's scratch its `$TMPDIR`, wherever it runs. Another
    // live process of the node on another machine is no reason to refuse it:
    // their write-backs merge per path (`node_scratch::merge`).
    let node_scratch = cairn_core::internal::node_scratch::grant_for_run(
        orch,
        run_context.map(|ctx| ctx.run_id.as_str()),
        job_id,
    )
    .await?;
    Ok(ResidentProcessSpec {
        preview: None,
        stdout_framing: ResidentStreamFraming::Lines,
        runtime_packages,
        program,
        args,
        launch_command: None,
        cwd: String::new(),
        cwd_root: ResidentProcessCwdRoot::Checkout,
        env,
        sandbox_mode,
        sandbox_policy,
        runtime_assets: vec![ResidentRuntimeAsset {
            path: asset.into(),
            data: body.as_bytes().to_vec(),
        }],
        io: ResidentProcessIoMode::Pipe,
        node_scratch,
        relay: None,
    })
}

/// The environment a REPL's interpreter carries to whichever machine runs it.
///
/// A REPL is a resident process placed on its owner's cell, and that cell may be
/// on an enrolled remote, so like a placed batch and a terminal it states only
/// what stays true wherever it lands: the run identity all three share
/// ([`cairn_core::internal::runs::batches::process_env::placed_process_env`]) and its route back to the
/// runner. The machine half — `HOME`, `USER`, `PATH`, `CAIRN_HOME`, the temp
/// directories, and the XDG, uv, and bun cache variables — is the executor's own
/// environment, which it layers this vector over. Composing a REPL with the
/// host-spawn helper instead shipped this runner's `CAIRN_HOME`, its uv cache,
/// its jj and git worktree configuration, and its build-service wrapper to
/// every cell, where each one named a path on the controller.
///
/// The route is the terminal's, added when it starts: a REPL has no per-batch
/// relay capability, so `@cairn/sdk` and an in-REPL `cairn` call reach the
/// runner through its executor's resident relay, with a capability for this
/// one process ([`cairn_core::internal::fleet::residency::route_resident_callbacks`]).
fn repl_process_env(
    run_id: Option<&str>,
    home_uri: Option<&str>,
    managed_branch: Option<&str>,
) -> Vec<(String, String)> {
    cairn_core::internal::runs::batches::process_env::placed_process_env(
        run_id,
        home_uri,
        None,
        managed_branch,
        None,
    )
}

/// Start an eval server in an executor residency.
///
/// `selector` names the machine the REPL must run on, under the same
/// create-time rule a terminal follows (`fleet::residency::place_for_resident_process`):
/// placed there, its idle environment re-homed there, or refused naming what
/// holds the environment elsewhere. `None` joins the environment wherever it is.
#[allow(clippy::too_many_arguments)]
pub async fn spawn_session(
    orch: &Orchestrator,
    job_id: &str,
    project_id: &str,
    cwd: &str,
    run_context: Option<&RunContext>,
    interpreter: ReplLang,
    slug: &str,
    deps: &[String],
    selector: Option<&ExecutorSelector>,
) -> Result<Arc<ReplSession>, String> {
    use cairn_core::internal::storage::RowExt;
    let job = job_id.to_string();
    let (branch, base_branch, repo_path) = orch.db.local.read(|conn| Box::pin(async move {
        let mut rows = conn.query("SELECT j.branch, j.base_branch, p.repo_path FROM jobs j JOIN projects p ON p.id=j.project_id WHERE j.id=?1", [job.as_str()]).await?;
        let row = rows.next().await?.ok_or_else(|| cairn_core::internal::storage::DbError::Row(format!("Job not found: {job}")))?;
        Ok((row.opt_text(0)?, row.opt_text(1)?, row.text(2)?))
    })).await.map_err(|e| e.to_string())?;
    // A job with neither is branchless by construction rather than incomplete: a
    // thread session is commit-fenced, owns no branch and no PR, and there is no
    // managed checkout to resolve for it. Its REPL lives in the project's live
    // checkout instead, exactly where its terminals already run, so the two share
    // one environment.
    let managed_branch = branch.or(base_branch);

    let mut process = process_spec(
        orch,
        job_id,
        project_id,
        cwd,
        &repo_path,
        managed_branch.as_deref(),
        run_context,
        interpreter,
        deps,
    )
    .await?;
    // A REPL is another long-lived process in its owner's one execution home, so
    // its interpreter sees the same installed packages, the same `$TMPDIR`, and
    // the same absolute paths as that owner's run batches and terminals.
    let fleet_config = cairn_core::config::settings::load_fleet(&orch.config_dir);
    let wait_horizon_unix_ms =
        cairn_core::internal::fleet::default_wait_horizon_unix_ms(&fleet_config);
    let surface = format!("REPL `{slug}`");
    let holder = match managed_branch {
        Some(_) => ResidencyHolder::Job {
            job_id: job_id.to_string(),
        },
        None => ResidencyHolder::ProjectTerminals {
            project_id: job_id.to_string(),
        },
    };
    let rehomed_from = cairn_core::internal::fleet::residency::place_for_resident_process(
        orch,
        &orch.db.local,
        &holder,
        Some(job_id),
        selector,
        &surface,
    )
    .await?;
    let fence = match managed_branch.as_deref() {
        Some(branch) => {
            let tip = cairn_core::internal::fleet::residency::resolve_logical_commit(
                orch,
                std::path::Path::new(&repo_path),
                branch,
            )
            .await?;
            let fence = cairn_core::internal::fleet::residency::acquire_job_residency(
                orch,
                &orch.db.local,
                job_id,
                &tip,
                wait_horizon_unix_ms,
                cairn_core::internal::fleet::unix_time_ms(),
                selector,
                None,
                &[],
                false,
                cairn_core::internal::fleet::HostedWork::floor(),
            )
            .await
            .map_err(|refusal| {
                format!(
                    "Could not start {surface}: {}. Nothing was started.",
                    refusal.diagnostic
                )
            })?;
            cairn_core::internal::fleet::residency::refresh(orch, &fence, &tip).await?;
            fence
        }
        // The live checkout is externally owned and always at its own HEAD, so
        // there is no checkout to force to a commit here and no refresh to send:
        // a refresh would be Cairn moving somebody else's working tree.
        None => {
            let owner_ref =
                cairn_core::internal::fleet::residency::job_residence(&orch.db.local, job_id)
                    .await
                    .ok()
                    .map(|residence| residence.owner_ref);
            let mut request =
                cairn_core::internal::fleet::residency::live_checkout_residency_request(
                    job_id,
                    project_id,
                    &repo_path,
                    owner_ref,
                    wait_horizon_unix_ms,
                )
                .await?;
            request.executor = selector.cloned();
            let fence = cairn_core::internal::fleet::residency::acquire(orch, request)
                .await
                .map_err(|refusal| {
                    format!(
                        "Could not start {surface}: {}. Nothing was started.",
                        refusal.diagnostic
                    )
                })?;
            let _ = cairn_core::internal::fleet::residency::renew(orch, &fence).await;
            fence
        }
    };

    // Acquisition rejoins an environment wherever it already is, so the
    // selector is judged once more against the machine it came up on. Nothing
    // is released on a mismatch: the environment is the job's.
    let machine = cairn_core::internal::fleet::residency::verify_resident_landing(
        orch,
        &fence.holder,
        selector,
        &surface,
    )?;
    let landing = cairn_core::internal::fleet::residency::ResidentLanding {
        machine,
        rehomed_from,
    };

    // Process keys are unique within the home, so a REPL names itself by slug
    // rather than claiming the one generic key.
    let key = format!("repl:{slug}");
    // An interpreter reaches this runner through its executor's relay, with a
    // capability for this one process.
    match cairn_core::internal::fleet::residency::route_resident_callbacks(
        orch,
        &fence.holder,
        &key,
        Some(job_id),
        run_context.map(|ctx| ctx.run_id.as_str()),
        std::mem::take(&mut process.env),
    ) {
        Ok(cairn_core::internal::fleet::residency::RoutedResidentEnv { env, relay }) => {
            process.env = env;
            process.relay = Some(relay);
        }
        Err(error) => {
            let _ = cairn_core::internal::fleet::residency::release(orch, &fence).await;
            return Err(format!(
                "Could not start {surface}: {error}. Nothing was started."
            ));
        }
    }
    // Subscribed before the start so the interpreter's first frames are not
    // missed; the generation it filters on is named once the start returns.
    let (tx, rx) = mpsc::sync_channel(2);
    let alive = Arc::new(AtomicBool::new(true));
    let death = Arc::new(Mutex::new(ReplDeath::default()));
    let started_generation = Arc::new(AtomicU64::new(0));
    let events = orch
        .fleet
        .subscribe_resident_process_events(protocol_listener(
            fence.clone(),
            key.clone(),
            started_generation.clone(),
            alive.clone(),
            death.clone(),
            tx,
        ));
    let started = orch
        .fleet
        .operate_residency_as(
            orch,
            ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: key.clone(),
                kind: ResidentProcessKind::Repl {
                    slug: slug.to_string(),
                },
                // A REPL session declares nothing: an idle interpreter and one
                // grinding through a dataframe are the same live process, and
                // only measurement can tell them apart.
                reservation: None,
                process: Box::new(process),
            },
            Some(job_id.to_string()),
        )
        .await;
    let ResidencyResult::State { cell } = started else {
        let _ = cairn_core::internal::fleet::residency::release(orch, &fence).await;
        return Err(format!("failed to start REPL: {started:?}"));
    };
    let Some(generation) = cell.occupancy.processes.get(&key).map(|p| p.generation) else {
        let _ = cairn_core::internal::fleet::residency::stop(orch, &fence, &key).await;
        return Err("REPL start returned no process generation".to_string());
    };
    started_generation.store(generation, Ordering::Release);
    // The process is up, so open a generation on the durable row: insert it on a
    // first create, or bump an exited row back to running on a resume. Doing this
    // after the spawn means a failed spawn never leaves a row claiming to run.
    let project_ref = (!project_id.is_empty()).then_some(project_id);
    let record =
        match store::begin(&orch.db.local, job_id, project_ref, slug, interpreter, deps).await {
            Ok(record) => record,
            Err(error) => {
                let _ = cairn_core::internal::fleet::residency::stop(orch, &fence, &key).await;
                return Err(format!("failed to record REPL '{slug}': {error}"));
            }
        };
    let start_seq = store::next_seq(&orch.db.local, &record.id)
        .await
        .unwrap_or(0);
    let session = Arc::new(ReplSession::new(
        interpreter,
        record.id.clone(),
        record.project_id.clone(),
        record.generation,
        fence.clone(),
        landing,
        managed_branch
            .clone()
            .map(|branch| (std::path::PathBuf::from(&repo_path), branch)),
        key,
        generation,
        rx,
        alive,
        death,
        events,
        start_seq,
    ));
    let ro = orch.clone();
    let rf = fence;
    let rs = Arc::downgrade(&session);
    cairn_common::task::spawn(async move {
        let mut i = tokio::time::interval(Duration::from_secs(60));
        i.tick().await;
        loop {
            i.tick().await;
            let Some(s) = rs.upgrade() else { break };
            if !s.is_alive() {
                break;
            }
            if cairn_core::internal::fleet::residency::renew(&ro, &rf)
                .await
                .is_err()
            {
                s.mark_dead();
                break;
            }
        }
    });
    Ok(session)
}

/// What a session hears of its interpreter: stdout reassembled into protocol
/// lines on `lines`, and `alive` cleared the moment the stream can no longer be
/// trusted — the process exited, a frame outgrew [`FRAME_CAP`], or a line could
/// not be queued. Once a line is lost, every later response would answer the
/// wrong request, so the session is dead rather than merely slow. Stderr and
/// the exit code go to `death`, recorded before `alive` clears so whoever sees
/// the session dead also sees why.
///
/// Events for any other process are ignored, and so, once `generation` is
/// non-zero, are events from any other generation of this one: a process
/// restarted under the same key and fence must not feed an older session.
/// Before the start names its generation, nothing is known to filter on.
fn protocol_listener(
    fence: ResidencyFence,
    process_key: String,
    generation: Arc<AtomicU64>,
    alive: Arc<AtomicBool>,
    death: Arc<Mutex<ReplDeath>>,
    lines: mpsc::SyncSender<String>,
) -> impl Fn(ResidentProcessEvent) + Send + Sync + 'static {
    let buffer = Mutex::new(Vec::<u8>::new());
    move |event| {
        let expected = generation.load(Ordering::Acquire);
        if event.holder != fence.holder
            || event.incarnation_id != fence.incarnation_id
            || event.cell_epoch != fence.cell_epoch
            || event.process_key != process_key
            || (expected != 0 && event.process_generation != expected)
        {
            return;
        }
        match event.event {
            ResidentProcessEventKind::StorageStopped { evidence } => {
                if let Ok(mut death) = death.lock() {
                    death.evidence = Some(evidence);
                }
                // No new eval may run under a latched protective stop.
                // This marks the session unavailable, not the process exited.
                alive.store(false, Ordering::Release);
            }
            ResidentProcessEventKind::Output {
                stream: ResidentProcessStream::Stdout,
                data,
                ..
            } => {
                let Ok(mut buffer) = buffer.lock() else {
                    return;
                };
                if buffer.len().saturating_add(data.len()) > FRAME_CAP {
                    buffer.clear();
                    alive.store(false, Ordering::Release);
                    let _ = lines.try_send("oversized REPL protocol frame".to_string());
                    return;
                }
                buffer.extend(data);
                while let Some(i) = buffer.iter().position(|x| *x == b'\n') {
                    let line = String::from_utf8_lossy(&buffer[..i]).into_owned();
                    buffer.drain(..=i);
                    if lines.try_send(line).is_err() {
                        alive.store(false, Ordering::Release);
                        break;
                    }
                }
            }
            ResidentProcessEventKind::Output {
                stream: ResidentProcessStream::Stderr,
                data,
                ..
            } => {
                tracing::debug!(diagnostic=%String::from_utf8_lossy(&data),"REPL stderr");
                if let Ok(mut death) = death.lock() {
                    death.hear_stderr(&data);
                }
            }
            ResidentProcessEventKind::State {
                status:
                    ResidentProcessStatus::Exited {
                        exit_code,
                        evidence,
                        ..
                    },
            } => {
                if let Ok(mut death) = death.lock() {
                    death.exit = Some(exit_code);
                    if evidence.is_some() {
                        death.evidence = evidence;
                    }
                }
                alive.store(false, Ordering::Release);
            }
            _ => {}
        }
    }
}

/// Render a REPL read: a status banner plus the live namespace.
///
/// The banner is driven by the durable row, so an exited REPL reads as *exited*
/// with its fate and its transcript intact rather than as `not found` — death is
/// the most significant event in a REPL's life and must be legible. The registry
/// contributes only liveness and uptime for the current generation. Stays
/// synchronous and infallible: everything it renders was already loaded.
pub fn render_status(
    slug: &str,
    record: Option<&store::ReplRecord>,
    session: Option<&Arc<ReplSession>>,
) -> String {
    let Some(record) = record else {
        return format!(
            "[repl {slug}: not found] No REPL named '{slug}' for this node. {}",
            create_hint(slug)
        );
    };
    let live = session.filter(|s| s.is_alive());
    let running = live.is_some() && record.status == ReplRowStatus::Running;

    let mut banner = format!("[repl {slug}: {}", record.interpreter.label());
    if running {
        let uptime = live
            .and_then(|s| s.created_at().elapsed().ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        match live.and_then(|s| s.landing().machine.as_deref()) {
            Some(machine) => banner.push_str(&format!(", running on {machine}, up {uptime}s")),
            None => banner.push_str(&format!(", running, up {uptime}s")),
        }
    } else {
        let reason = record.exit_reason.unwrap_or(ReplExitReason::Closed);
        banner.push_str(&format!(", exited ({})", reason.as_str()));
    }
    banner.push_str(&format!(", gen {}", record.generation));
    banner.push_str(&format!(
        ", {} exchange{}",
        record.exchange_count,
        if record.exchange_count == 1 { "" } else { "s" }
    ));
    if record.bindings.is_empty() {
        banner.push_str(", no bindings");
    } else {
        banner.push_str(&format!(", {} bindings", record.bindings.len()));
    }
    banner.push(']');

    let mut out = banner;
    if !record.bindings.is_empty() {
        let name_width = record
            .bindings
            .iter()
            .map(|b| b.name.len())
            .max()
            .unwrap_or(0);
        let kind_width = record
            .bindings
            .iter()
            .map(|b| b.kind.len())
            .max()
            .unwrap_or(0);
        for binding in &record.bindings {
            out.push('\n');
            match binding.info.as_deref() {
                Some(info) => out.push_str(&format!(
                    "{:name_width$}  {:kind_width$}  {info}",
                    binding.name, binding.kind
                )),
                None => out.push_str(&format!("{:name_width$}  {}", binding.name, binding.kind)),
            }
        }
    }
    if record.interpreter == ReplLang::Typescript {
        out.push_str(
            "\n(binding introspection is python-only: a TS REPL's top-level declarations live \
             in the global lexical environment, which has no enumeration API)",
        );
    }
    if !running {
        let reason = record.exit_reason.unwrap_or(ReplExitReason::Closed);
        out.push_str(&format!(
            "\nThis REPL is not running ({}). Its transcript is kept. Resume it with \
             write cairn:~/repl/{slug} {{mode:\"create\"}} — the interpreter and deps are \
             inherited and the transcript continues, but THE NAMESPACE STARTS EMPTY. \
             Discard it instead with mode:\"delete\".",
            reason.describe()
        ));
    }
    out
}

/// Resolve the job id a `NodeRepl` URI's coordinates address.
///
/// Owner-aware through the shared resolver, so a thread session's REPL resolves
/// to its session job. This was a sixth issue-shaped copy of the coordinate
/// query: `repl/<slug>` from a thread normalized, reached dispatch, and then
/// failed here with a `0/0` placeholder in the error — exactly the leak the
/// reserved coordinate exists to prevent.
pub async fn resolve_node_repl_job_id(
    db: &cairn_core::internal::storage::LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
) -> Option<String> {
    cairn_core::internal::jobs::queries::job_id_for_node_coordinate(
        db,
        project_key,
        number,
        exec_seq,
        node_id,
        None,
    )
    .await
    .ok()
    .flatten()
}

#[cfg(test)]
mod process_env_tests {
    use super::repl_process_env;

    /// A REPL opened from the UI carries no run, so it claims none, and a
    /// branchless thread REPL names no branch.
    #[test]
    fn an_unowned_branchless_repl_carries_nothing() {
        let env = repl_process_env(None, Some("cairn://p/cairn/thread"), None);
        assert!(env.is_empty(), "{env:?}");
    }
}

#[cfg(test)]
mod protocol_listener_tests {
    use super::*;

    /// A [`protocol_listener`] fed directly, with the flag and channel a session
    /// would hold.
    struct Listener {
        feed: Box<dyn Fn(ResidentProcessEvent)>,
        generation: Arc<AtomicU64>,
        alive: Arc<AtomicBool>,
        death: Arc<Mutex<ReplDeath>>,
        lines: mpsc::Receiver<String>,
    }

    fn listener() -> Listener {
        let (tx, lines) = mpsc::sync_channel(2);
        let generation = Arc::new(AtomicU64::new(0));
        let alive = Arc::new(AtomicBool::new(true));
        let death = Arc::new(Mutex::new(ReplDeath::default()));
        let feed = protocol_listener(
            repl_fence(),
            "repl:py".into(),
            generation.clone(),
            alive.clone(),
            death.clone(),
            tx,
        );
        Listener {
            feed: Box::new(feed),
            generation,
            alive,
            death,
            lines,
        }
    }

    fn repl_fence() -> ResidencyFence {
        ResidencyFence {
            holder: ResidencyHolder::Job {
                job_id: "job".into(),
            },
            incarnation_id: "incarnation".into(),
            cell_epoch: 7,
        }
    }

    fn repl_event(
        process_generation: u64,
        event: ResidentProcessEventKind,
    ) -> ResidentProcessEvent {
        let fence = repl_fence();
        ResidentProcessEvent {
            holder: fence.holder,
            incarnation_id: fence.incarnation_id,
            cell_epoch: fence.cell_epoch,
            process_key: "repl:py".into(),
            process_generation,
            event,
        }
    }

    fn stdout(data: &[u8]) -> ResidentProcessEventKind {
        ResidentProcessEventKind::Output {
            sequence: 1,
            stream: ResidentProcessStream::Stdout,
            data: data.to_vec(),
        }
    }

    fn stderr(data: &[u8]) -> ResidentProcessEventKind {
        ResidentProcessEventKind::Output {
            sequence: 1,
            stream: ResidentProcessStream::Stderr,
            data: data.to_vec(),
        }
    }

    fn exited(exit_code: i32) -> ResidentProcessEventKind {
        ResidentProcessEventKind::State {
            status: ResidentProcessStatus::Exited {
                finished_at_unix_ms: 1,
                exit_code: Some(exit_code),
                restartable: false,
                executor_lost: false,
                evidence: None,
            },
        }
    }

    /// A dropped line means every later response answers the wrong request, so
    /// the flag the session reads must drop with it, long after spawn.
    #[test]
    fn a_line_the_session_cannot_queue_reads_as_dead() {
        let l = listener();
        l.generation.store(3, Ordering::Release);
        (l.feed)(repl_event(3, stdout(b"{}\n")));
        assert!(l.alive.load(Ordering::Acquire));
        (l.feed)(repl_event(3, stdout(b"{}\n{}\n")));
        assert!(!l.alive.load(Ordering::Acquire));
        assert_eq!(l.lines.try_iter().count(), 2);
    }

    #[test]
    fn an_oversized_frame_reads_as_dead_and_wakes_the_waiter() {
        let l = listener();
        l.generation.store(3, Ordering::Release);
        (l.feed)(repl_event(3, stdout(&vec![b'x'; FRAME_CAP + 1])));
        assert!(!l.alive.load(Ordering::Acquire));
        assert_eq!(
            l.lines.try_recv().as_deref(),
            Ok("oversized REPL protocol frame")
        );
    }

    /// A process restarted under the same key and fence must not feed, or
    /// kill, the session of the generation before it.
    #[test]
    fn once_started_a_session_hears_only_its_own_generation() {
        let l = listener();
        // Before the start names a generation there is nothing to filter on,
        // and the interpreter's first frames must not be missed.
        (l.feed)(repl_event(3, stdout(b"early\n")));
        assert_eq!(l.lines.try_recv().as_deref(), Ok("early"));

        l.generation.store(3, Ordering::Release);
        (l.feed)(repl_event(2, stdout(b"stale\n")));
        (l.feed)(repl_event(2, stderr(b"stale stderr\n")));
        (l.feed)(repl_event(2, exited(1)));
        assert!(l.lines.try_recv().is_err());
        assert!(l.alive.load(Ordering::Acquire));
        assert_eq!(l.death.lock().unwrap().describe(), None);

        // Its own death is kept, so a send that finds it dead can say why.
        (l.feed)(repl_event(
            3,
            stderr(b"sandbox-exec: sandbox_apply: Operation not permitted\n"),
        ));
        (l.feed)(repl_event(3, exited(71)));
        assert!(!l.alive.load(Ordering::Acquire));
        assert_eq!(
            l.death.lock().unwrap().describe().as_deref(),
            Some(
                "The interpreter exited with code 71: \
                 `sandbox-exec: sandbox_apply: Operation not permitted`."
            )
        );
    }
}

#[cfg(test)]
mod eval_server_tests {
    use super::*;
    use crate::repl::send::ReplResponse;
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Child, Command, Stdio};

    /// A live python eval-server subprocess for direct JSON-in/JSON-out tests.
    struct EvalServer {
        child: Child,
        stdin: std::process::ChildStdin,
        stdout: BufReader<std::process::ChildStdout>,
        _dir: tempfile::TempDir,
    }

    impl EvalServer {
        /// Spawn `<program> <materialized script>`, or `None` if the interpreter
        /// is not available in the test environment (so the caller can skip).
        fn start_with(program: &str, filename: &str, body: &str) -> Option<Self> {
            let dir = tempfile::tempdir().ok()?;
            let script = dir.path().join(filename);
            std::fs::write(&script, body).ok()?;
            let mut child = Command::new(program)
                .arg(&script)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .ok()?;
            let stdin = child.stdin.take()?;
            let stdout = BufReader::new(child.stdout.take()?);
            Some(Self {
                child,
                stdin,
                stdout,
                _dir: dir,
            })
        }

        /// Spawn `python3 <materialized eval_server.py>`, or `None` if python3 is
        /// not available in the test environment.
        fn start() -> Option<Self> {
            Self::start_with("python3", "eval_server.py", PYTHON_EVAL_SERVER)
        }

        /// Spawn `bun <materialized eval_server.ts>`, or `None` if bun is not
        /// available in the test environment.
        fn start_ts() -> Option<Self> {
            Self::start_with("bun", "eval_server.ts", TYPESCRIPT_EVAL_SERVER)
        }

        fn eval(&mut self, code: &str) -> ReplResponse {
            self.send_raw(&serde_json::json!({ "code": code }).to_string())
        }

        /// Write one raw framed line and read one framed response — used to drive
        /// a deliberately malformed request past the `eval` JSON wrapper.
        fn send_raw(&mut self, raw: &str) -> ReplResponse {
            self.stdin.write_all(raw.as_bytes()).unwrap();
            self.stdin.write_all(b"\n").unwrap();
            self.stdin.flush().unwrap();
            let mut line = String::new();
            self.stdout.read_line(&mut line).unwrap();
            serde_json::from_str(&line)
                .unwrap_or_else(|e| panic!("unparseable response {line:?}: {e}"))
        }
    }

    impl Drop for EvalServer {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    #[test]
    fn state_persists_across_requests() {
        let Some(mut server) = EvalServer::start() else {
            eprintln!("skipping: python3 not available");
            return;
        };
        assert!(server.eval("x = 41").succeeded());
        let r = server.eval("x + 1");
        assert!(r.succeeded());
        assert_eq!(r.value.as_deref(), Some("42"));
    }

    #[test]
    fn trailing_expression_yields_value_statement_does_not() {
        let Some(mut server) = EvalServer::start() else {
            return;
        };
        let expr = server.eval("1 + 2");
        assert_eq!(expr.value.as_deref(), Some("3"));
        let stmt = server.eval("y = 5");
        assert_eq!(stmt.value, None);
    }

    #[test]
    fn print_captured_without_breaking_framing() {
        let Some(mut server) = EvalServer::start() else {
            return;
        };
        let r = server.eval("print('hello')\nprint('world')");
        assert!(r.succeeded());
        assert_eq!(r.stdout, "hello\nworld\n");
        // A later request still frames correctly (stdout was restored).
        assert_eq!(server.eval("7 * 6").value.as_deref(), Some("42"));
    }

    #[test]
    fn exception_returns_error_with_traceback() {
        let Some(mut server) = EvalServer::start() else {
            return;
        };
        let r = server.eval("1 / 0");
        assert!(!r.succeeded());
        assert_eq!(r.kind, "error");
        let err = r.error.unwrap_or_default();
        assert!(err.contains("ZeroDivisionError"), "got: {err}");
    }

    #[test]
    fn stderr_is_captured() {
        let Some(mut server) = EvalServer::start() else {
            return;
        };
        let r = server.eval("import sys\nsys.stderr.write('oops')");
        assert!(r.succeeded());
        assert_eq!(r.stderr, "oops");
    }

    // A raw fd-1 write bypasses `sys.stdout` entirely. It must be captured (not
    // written to the protocol stream), and the NEXT response must still be the
    // correct one — i.e. the stream is not desynchronized.
    #[test]
    fn direct_fd_stdout_write_does_not_corrupt_framing() {
        let Some(mut server) = EvalServer::start() else {
            return;
        };
        let r = server.eval("import os\nos.write(1, b'raw\\n')");
        assert!(r.succeeded(), "got: {r:?}");
        assert_eq!(r.stdout, "raw\n");
        // Framing intact: the following send gets its own response, not the
        // previous one.
        assert_eq!(server.eval("40 + 2").value.as_deref(), Some("42"));
    }

    // A raw fd-2 write is captured as stderr, not leaked or lost.
    #[test]
    fn direct_fd_stderr_write_is_captured() {
        let Some(mut server) = EvalServer::start() else {
            return;
        };
        let r = server.eval("import os\nos.write(2, b'boom')");
        assert!(r.succeeded(), "got: {r:?}");
        assert_eq!(r.stderr, "boom");
        assert_eq!(server.eval("1 + 1").value.as_deref(), Some("2"));
    }

    // Every eval response carries a snapshot of the namespace, because a
    // namespace can only change as the result of a send.
    #[test]
    fn python_reports_its_namespace_on_every_response() {
        let Some(mut server) = EvalServer::start() else {
            return;
        };
        let bound = server.eval("x = 5\nrows = [1, 2, 3]");
        let vars = bound.vars.unwrap_or_default();
        let x = vars
            .iter()
            .find(|b| b.name == "x")
            .unwrap_or_else(|| panic!("expected x: {vars:?}"));
        assert_eq!(x.kind, "int");
        assert_eq!(x.info.as_deref(), Some("5"));
        let rows = vars.iter().find(|b| b.name == "rows").expect("rows listed");
        assert_eq!(rows.kind, "list");
        assert_eq!(rows.info.as_deref(), Some("len 3"));
        // Interpreter machinery is not a user binding.
        assert!(!vars.iter().any(|b| b.name.starts_with("__")), "{vars:?}");

        // A block that raised part-way through still mutated the namespace, so
        // the error path must snapshot too.
        let failed = server.eval("partial = 1\nraise ValueError('boom')");
        assert!(!failed.succeeded());
        assert!(
            failed
                .vars
                .unwrap_or_default()
                .iter()
                .any(|b| b.name == "partial"),
            "an error response must still report the namespace"
        );
    }

    // Listing what is bound must never execute user code, so a value whose
    // `__repr__` and `__len__` both raise still lists cleanly and cannot fail the
    // send it rode back on.
    #[test]
    fn hostile_bindings_cannot_break_a_send() {
        let Some(mut server) = EvalServer::start() else {
            return;
        };
        let r = server.eval(
            "class Hostile:\n    def __repr__(self): raise RuntimeError('nope')\n    def __len__(self): raise RuntimeError('nope')\nh = Hostile()",
        );
        assert!(r.succeeded(), "got: {r:?}");
        let vars = r.vars.unwrap_or_default();
        let h = vars
            .iter()
            .find(|b| b.name == "h")
            .unwrap_or_else(|| panic!("expected h: {vars:?}"));
        assert_eq!(h.kind, "Hostile");
        assert_eq!(h.info, None, "a raising __repr__/__len__ yields no info");
        // Framing and the session survive.
        assert_eq!(server.eval("1 + 1").value.as_deref(), Some("2"));
    }

    // --- typescript / bun eval-server (parity + deltas). Each skips when `bun`
    // is absent, mirroring the python3 guard. ---

    #[test]
    fn ts_state_and_defs_persist_across_requests() {
        let Some(mut server) = EvalServer::start_ts() else {
            eprintln!("skipping: bun not available");
            return;
        };
        // bare, const, function, and class declarations all carry over.
        assert!(server.eval("x = 40").succeeded());
        assert!(server.eval("const y = 2").succeeded());
        assert_eq!(server.eval("x + y").value.as_deref(), Some("42"));
        assert!(server.eval("function dbl(n){ return n * 2 }").succeeded());
        assert_eq!(server.eval("dbl(21)").value.as_deref(), Some("42"));
        assert!(server.eval("class C { get v(){ return 7 } }").succeeded());
        assert_eq!(server.eval("new C().v").value.as_deref(), Some("7"));
    }

    #[test]
    fn ts_trailing_expression_yields_value_statement_does_not() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        // Object/array/null literals survive (deadCodeElimination disabled).
        assert_eq!(server.eval("1 + 2").value.as_deref(), Some("3"));
        assert!(server.eval("({a:1})").value.is_some());
        assert_eq!(server.eval("null").value.as_deref(), Some("null"));
        assert_eq!(server.eval("let z = 5").value, None);
    }

    #[test]
    fn ts_console_and_subprocess_captured_without_breaking_framing() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        let r = server.eval("console.log('hello'); console.log('world')");
        assert!(r.succeeded(), "got: {r:?}");
        assert_eq!(r.stdout, "hello\nworld\n");
        assert_eq!(server.eval("console.error('oops')").stderr, "oops\n");
        // A subprocess inheriting the eval-server's fds lands in the capture, not
        // the protocol stream.
        let sub = server.eval("Bun.spawnSync(['printf', 'rawsub'], { stdout: 'inherit' })");
        assert!(sub.succeeded(), "got: {sub:?}");
        assert!(sub.stdout.contains("rawsub"), "stdout: {:?}", sub.stdout);
        // Framing intact several sends later.
        assert_eq!(server.eval("6 * 7").value.as_deref(), Some("42"));
    }

    #[test]
    fn ts_error_returns_stack() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        let r = server.eval("throw new Error('boom')");
        assert!(!r.succeeded());
        assert_eq!(r.kind, "error");
        assert!(r.error.unwrap_or_default().contains("boom"));
    }

    #[test]
    fn ts_typescript_annotations_are_stripped() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        assert_eq!(
            server.eval("const n: number = 9; n").value.as_deref(),
            Some("9")
        );
    }

    #[test]
    fn ts_top_level_await_bare_assignment_persists_and_notes_declarations() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        // Bare assignment in an awaiting (auto-wrapped) send persists.
        assert!(server.eval("g = await Promise.resolve(100)").succeeded());
        assert_eq!(server.eval("g").value.as_deref(), Some("100"));
        // A `const`/`let`/etc. in an awaiting send does NOT persist, and the
        // response carries a `note` telling the agent to use bare assignment.
        let decl = server.eval("const h = await Promise.resolve(1)");
        assert!(decl.succeeded(), "got: {decl:?}");
        assert!(decl.note.is_some(), "expected a note, got: {decl:?}");
    }

    #[test]
    fn ts_top_level_return_yields_value() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        // Bare top-level return (no await) is retried through the async wrap.
        assert_eq!(server.eval("return 5 + 5").value.as_deref(), Some("10"));
        // Top-level await plus return also yields the returned value.
        let r = server.eval("const os = await import('node:os'); return typeof os.tmpdir");
        assert_eq!(r.value.as_deref(), Some("\"function\""));
    }

    #[test]
    fn ts_static_import_returns_clear_error() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        let r = server.eval("import x from 'node:os'");
        assert!(!r.succeeded());
        // The server survives the rejected import and keeps framing.
        assert_eq!(server.eval("1 + 1").value.as_deref(), Some("2"));
    }

    #[test]
    fn ts_user_thrown_syntaxerror_does_not_double_execute() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        assert!(server.eval("count = 0").succeeded());
        // A user-thrown SyntaxError must NOT be mistaken for a top-level-return
        // parse error and retried (which would run the side effect twice).
        let r = server.eval("count++; throw new SyntaxError('nope')");
        assert!(!r.succeeded());
        assert_eq!(server.eval("count").value.as_deref(), Some("1"));
    }

    #[test]
    fn ts_malformed_request_is_framed_error() {
        let Some(mut server) = EvalServer::start_ts() else {
            return;
        };
        let r = server.send_raw("not json at all");
        assert!(!r.succeeded());
        // Still alive and framing correctly.
        assert_eq!(server.eval("2 + 2").value.as_deref(), Some("4"));
    }
}
