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
use cairn_core::internal::execution::repl::state::{ReplDeath, ReplSession};
use cairn_core::internal::execution::repl::store::{self, ReplExitReason, ReplRowStatus};
use cairn_core::internal::execution::repl::ReplExchangeStatus;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::run_context::RunContext;

const FRAME_CAP: usize = 1024 * 1024;

const PYTHON_EVAL_SERVER: &str = include_str!("eval_server.py");

const TYPESCRIPT_EVAL_SERVER: &str = include_str!("eval_server.ts");

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplInfo {
    pub job_id: String,
    pub slug: String,
    pub interpreter: String,
    pub created_at: i64,
    pub generation: i64,
    pub status: String,
    pub exit_reason: Option<String>,
    pub last_status: Option<ReplExchangeStatus>,
    pub alive: bool,
    pub busy: bool,
}

pub async fn repl_sandbox(
    orch: &Orchestrator,
    job_id: &str,
    project_id: &str,
    scratch_cwd: &str,
    repo_path: &str,
    managed_branch: Option<&str>,
    run_context: Option<&RunContext>,
) -> Result<
    (
        ProcessSandboxMode,
        Option<cairn_core_base::services::sandbox::SandboxPolicy>,
    ),
    String,
> {
    use cairn_core::internal::runs::batches::sandbox_policy;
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
        None => cairn_core_base::jobs::queries::latest_run_id_for_job(&orch.db.local, job_id).await,
    };
    let decision = sandbox_policy::decide_resident_confinement(
        orch,
        policy_checkout,
        checkout_kind,
        fence_run_id.as_deref(),
        Some(project_id),
        None,
    )
    .await?;
    let confinement = sandbox_policy::confine_resident(
        orch,
        decision,
        policy_checkout,
        checkout_kind,
        fence_run_id.as_deref(),
        None,
    )
    .await;
    let mode = confinement.sandbox_mode(checkout_kind);
    let policy = confinement.fenced().map(|(policy, _)| policy.clone());
    Ok((mode, policy))
}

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
    slug: &str,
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
    .await
    .map_err(|reason| format!("Could not start REPL `{slug}`: {reason}. Nothing was started."))?;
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
    let node_scratch = cairn_core::internal::node_scratch::grant_for_run(
        orch,
        run_context.map(|ctx| ctx.run_id.as_str()),
        job_id,
    )
    .await?
    .map(|mut grant| {
        grant.holder_address = home_uri
            .as_deref()
            .map(|home| format!("{home}/repl/{slug}"))
            .filter(|address| cairn_uri::parse_uri(address).is_some());
        grant
    });
    Ok(ResidentProcessSpec {
        secret_env: Default::default(),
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
    use cairn_core_base::storage::RowExt;
    let job = job_id.to_string();
    let (branch, base_branch, repo_path) = orch.db.local.read(|conn| Box::pin(async move {
        let mut rows = conn.query("SELECT j.branch, j.base_branch, p.repo_path FROM jobs j JOIN projects p ON p.id=j.project_id WHERE j.id=?1", [job.as_str()]).await?;
        let row = rows.next().await?.ok_or_else(|| cairn_core_base::storage::DbError::Row(format!("Job not found: {job}")))?;
        Ok((row.opt_text(0)?, row.opt_text(1)?, row.text(2)?))
    })).await.map_err(|e| e.to_string())?;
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
        slug,
    )
    .await?;
    let fleet_config = cairn_core::config::settings::load_fleet(&orch.config_dir);
    let wait_horizon_unix_ms =
        cairn_core::internal::fleet::default_wait_horizon_unix_ms(&fleet_config);
    let surface = format!("REPL `{slug}`");
    let fenced = process.sandbox_mode.applies_fence();
    let checkout_kind = match managed_branch {
        Some(_) => cairn_core::internal::runs::batches::sandbox_policy::RunCheckout::AgentOwned,
        None => cairn_core::internal::runs::batches::sandbox_policy::RunCheckout::ProjectLive,
    };
    let holder = match managed_branch {
        Some(_) => ResidencyHolder::Job {
            job_id: job_id.to_string(),
        },
        None => ResidencyHolder::ProjectTerminals {
            project_id: job_id.to_string(),
        },
    };
    let allowed = cairn_core::internal::fleet::unfenced::for_resident(
        orch,
        fenced,
        checkout_kind,
        &holder,
        selector,
    )
    .await;
    let fenced_spawn = fenced && allowed.is_none();
    let rehomed_from = cairn_core::internal::fleet::residency::place_for_resident_process(
        orch,
        &orch.db.local,
        &holder,
        Some(job_id),
        selector,
        fenced_spawn,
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
                cairn_fleet::unix_time_ms(),
                selector,
                selector.and_then(|value| value.name.as_deref()),
                None,
                fenced_spawn,
                cairn_fleet::candidate::HostedWork::floor(),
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
            request.explicit_executor_name = selector.and_then(|value| value.name.clone());
            let fence =
                cairn_core::internal::fleet::residency::acquire(orch, request, fenced_spawn)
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

    let machine = cairn_core::internal::fleet::residency::verify_resident_landing(
        orch,
        &fence.holder,
        selector,
        &surface,
    )?;
    let unfenced = cairn_core::internal::fleet::unfenced::on_landing(
        orch,
        fenced,
        allowed.as_ref(),
        &fence.holder,
        &surface,
    )
    .await?;
    if unfenced.is_some() {
        process.sandbox_mode = ProcessSandboxMode::CredentialFloor;
        process.sandbox_policy = None;
    }
    let unfenced_executor_id = unfenced.as_ref().map(|machine| machine.executor_id.clone());
    let landing = cairn_core::internal::fleet::residency::ResidentLanding {
        machine,
        rehomed_from,
        unfenced,
    };

    let key = format!("repl:{slug}");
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
    // WHY: subscribe before the start so the interpreter's first frames are not
    // missed; the generation to filter on is known only once the start returns.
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
        .operate_residency_as(
            ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: key.clone(),
                kind: ResidentProcessKind::Repl {
                    slug: slug.to_string(),
                },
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
    let project_ref = (!project_id.is_empty()).then_some(project_id);
    let record =
        match store::begin(&orch.db.local, job_id, project_ref, slug, interpreter, deps).await {
            Ok(record) => record,
            Err(error) => {
                let _ = cairn_core::internal::fleet::residency::stop(orch, &fence, &key).await;
                return Err(format!("failed to record REPL '{slug}': {error}"));
            }
        };
    if let Err(error) =
        store::mark_unfenced(&orch.db.local, &record.id, unfenced_executor_id.as_deref()).await
    {
        let _ = cairn_core::internal::fleet::residency::stop(orch, &fence, &key).await;
        return Err(format!("failed to record REPL '{slug}': {error}"));
    }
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

// WHY: once `generation` is non-zero, other generations' events are ignored: a
// process restarted under the same key and fence must not feed an older session.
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

pub async fn resolve_node_repl_job_id(
    db: &cairn_core_base::storage::LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
) -> Option<String> {
    cairn_core_base::jobs::queries::job_id_for_node_coordinate(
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

    #[test]
    fn an_unowned_branchless_repl_carries_nothing() {
        let env = repl_process_env(None, Some("cairn://p/cairn/t/thread"), None);
        assert!(env.is_empty(), "{env:?}");
    }
}

#[cfg(test)]
mod protocol_listener_tests {
    use super::*;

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
                exit_signal: None,
                finished_at_unix_ms: 1,
                exit_code: Some(exit_code),
                restartable: false,
                executor_lost: false,
                evidence: None,
            },
        }
    }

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

    #[test]
    fn once_started_a_session_hears_only_its_own_generation() {
        let l = listener();
        (l.feed)(repl_event(3, stdout(b"early\n")));
        assert_eq!(l.lines.try_recv().as_deref(), Ok("early"));

        l.generation.store(3, Ordering::Release);
        (l.feed)(repl_event(2, stdout(b"stale\n")));
        (l.feed)(repl_event(2, stderr(b"stale stderr\n")));
        (l.feed)(repl_event(2, exited(1)));
        assert!(l.lines.try_recv().is_err());
        assert!(l.alive.load(Ordering::Acquire));
        assert_eq!(l.death.lock().unwrap().describe(), None);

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

    struct EvalServer {
        child: Child,
        stdin: std::process::ChildStdin,
        stdout: BufReader<std::process::ChildStdout>,
        _dir: tempfile::TempDir,
    }

    impl EvalServer {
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

        fn start() -> Option<Self> {
            Self::start_with("python3", "eval_server.py", PYTHON_EVAL_SERVER)
        }

        fn start_ts() -> Option<Self> {
            Self::start_with("bun", "eval_server.ts", TYPESCRIPT_EVAL_SERVER)
        }

        fn eval(&mut self, code: &str) -> ReplResponse {
            self.send_raw(&serde_json::json!({ "code": code }).to_string())
        }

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
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
        assert!(server.eval("x = 41").succeeded());
        let r = server.eval("x + 1");
        assert!(r.succeeded());
        assert_eq!(r.value.as_deref(), Some("42"));
    }

    #[test]
    fn trailing_expression_yields_value_statement_does_not() {
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
        let expr = server.eval("1 + 2");
        assert_eq!(expr.value.as_deref(), Some("3"));
        let stmt = server.eval("y = 5");
        assert_eq!(stmt.value, None);
    }

    #[test]
    fn print_captured_without_breaking_framing() {
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
        let r = server.eval("print('hello')\nprint('world')");
        assert!(r.succeeded());
        assert_eq!(r.stdout, "hello\nworld\n");
        assert_eq!(server.eval("7 * 6").value.as_deref(), Some("42"));
    }

    #[test]
    fn exception_returns_error_with_traceback() {
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
        let r = server.eval("1 / 0");
        assert!(!r.succeeded());
        assert_eq!(r.kind, "error");
        let err = r.error.unwrap_or_default();
        assert!(err.contains("ZeroDivisionError"), "got: {err}");
    }

    #[test]
    fn stderr_is_captured() {
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
        let r = server.eval("import sys\nsys.stderr.write('oops')");
        assert!(r.succeeded());
        assert_eq!(r.stderr, "oops");
    }

    #[test]
    fn direct_fd_stdout_write_does_not_corrupt_framing() {
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
        let r = server.eval("import os\nos.write(1, b'raw\\n')");
        assert!(r.succeeded(), "got: {r:?}");
        assert_eq!(r.stdout, "raw\n");
        assert_eq!(server.eval("40 + 2").value.as_deref(), Some("42"));
    }

    #[test]
    fn direct_fd_stderr_write_is_captured() {
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
        let r = server.eval("import os\nos.write(2, b'boom')");
        assert!(r.succeeded(), "got: {r:?}");
        assert_eq!(r.stderr, "boom");
        assert_eq!(server.eval("1 + 1").value.as_deref(), Some("2"));
    }

    #[test]
    fn python_reports_its_namespace_on_every_response() {
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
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
        assert!(!vars.iter().any(|b| b.name.starts_with("__")), "{vars:?}");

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

    #[test]
    fn hostile_bindings_cannot_break_a_send() {
        if cairn_common::skip_ledger::skip_without_python() {
            return;
        }
        let mut server = EvalServer::start().expect("eval server starts");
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
        assert_eq!(server.eval("1 + 1").value.as_deref(), Some("2"));
    }

    #[test]
    fn ts_state_and_defs_persist_across_requests() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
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
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        assert_eq!(server.eval("1 + 2").value.as_deref(), Some("3"));
        assert!(server.eval("({a:1})").value.is_some());
        assert_eq!(server.eval("null").value.as_deref(), Some("null"));
        assert_eq!(server.eval("let z = 5").value, None);
    }

    #[test]
    fn ts_console_and_subprocess_captured_without_breaking_framing() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        let r = server.eval("console.log('hello'); console.log('world')");
        assert!(r.succeeded(), "got: {r:?}");
        assert_eq!(r.stdout, "hello\nworld\n");
        assert_eq!(server.eval("console.error('oops')").stderr, "oops\n");
        let sub = server.eval("Bun.spawnSync(['printf', 'rawsub'], { stdout: 'inherit' })");
        assert!(sub.succeeded(), "got: {sub:?}");
        assert!(sub.stdout.contains("rawsub"), "stdout: {:?}", sub.stdout);
        assert_eq!(server.eval("6 * 7").value.as_deref(), Some("42"));
    }

    #[test]
    fn ts_error_returns_stack() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        let r = server.eval("throw new Error('boom')");
        assert!(!r.succeeded());
        assert_eq!(r.kind, "error");
        assert!(r.error.unwrap_or_default().contains("boom"));
    }

    #[test]
    fn ts_typescript_annotations_are_stripped() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        assert_eq!(
            server.eval("const n: number = 9; n").value.as_deref(),
            Some("9")
        );
    }

    #[test]
    fn ts_top_level_await_bare_assignment_persists_and_notes_declarations() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        assert!(server.eval("g = await Promise.resolve(100)").succeeded());
        assert_eq!(server.eval("g").value.as_deref(), Some("100"));
        let decl = server.eval("const h = await Promise.resolve(1)");
        assert!(decl.succeeded(), "got: {decl:?}");
        assert!(decl.note.is_some(), "expected a note, got: {decl:?}");
    }

    #[test]
    fn ts_top_level_return_yields_value() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        assert_eq!(server.eval("return 5 + 5").value.as_deref(), Some("10"));
        let r = server.eval("const os = await import('node:os'); return typeof os.tmpdir");
        assert_eq!(r.value.as_deref(), Some("\"function\""));
    }

    #[test]
    fn ts_static_import_returns_clear_error() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        let r = server.eval("import x from 'node:os'");
        assert!(!r.succeeded());
        assert_eq!(server.eval("1 + 1").value.as_deref(), Some("2"));
    }

    #[test]
    fn ts_user_thrown_syntaxerror_does_not_double_execute() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        assert!(server.eval("count = 0").succeeded());
        let r = server.eval("count++; throw new SyntaxError('nope')");
        assert!(!r.succeeded());
        assert_eq!(server.eval("count").value.as_deref(), Some("1"));
    }

    #[test]
    fn ts_malformed_request_is_framed_error() {
        if cairn_common::skip_ledger::skip_without_bun() {
            return;
        }
        let mut server = EvalServer::start_ts().expect("eval server starts");
        let r = server.send_raw("not json at all");
        assert!(!r.succeeded());
        assert_eq!(server.eval("2 + 2").value.as_deref(), Some("4"));
    }
}
