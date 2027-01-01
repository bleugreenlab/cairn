use super::{
    calls::{greet, idle_watch, read_events, retire, IdleStopHost, IncarnationEventHost},
    declaration::{Callback, ServicePackage, Transport},
    host::LeaseLaunchHost,
    network::{held_to_relay, permitted},
    state::{Cell, Incarnation, Phase, ServiceRef, ServiceSupervisor, CRASH_LIMIT, CRASH_WINDOW},
    types::{CallError, LaunchSpec, ServiceState, PLACEMENT_UNAVAILABLE},
    ServiceOwner,
};
use cairn_common::security::LeaseAudience;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex as StdMutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::{watch, Notify, Semaphore};

#[async_trait::async_trait]
pub trait ServiceBootHost:
    IncarnationEventHost + IdleStopHost + LeaseLaunchHost + Clone + 'static
{
    async fn mint_standing_run(&self, cell: &Cell) -> Result<String, CallError>;
    async fn thread_is_relay_only(&self, thread_id: &str) -> Result<bool, String>;
    fn standing_credential(
        &self,
        run_id: &str,
        home: &str,
        callback: &super::types::ResidentCallback,
    ) -> Result<(LeaseAudience, String), CallError>;
    async fn register_standing_run(
        &self,
        cell: &Cell,
        generation: u64,
        run_id: &str,
        lease_service_id: Option<String>,
    );
    async fn finalize_standing_run(&self, project_id: &str, run_id: &str, reason: &str);
    fn inactive_callback_audience(&self) -> Result<LeaseAudience, CallError>;
    async fn probe_native_service(
        &self,
        cell: &Arc<Cell>,
        spec: &LaunchSpec,
        incarnation: &Incarnation,
        phase_rx: &mut watch::Receiver<Phase>,
    ) -> Result<(), String>;
    async fn log_boot(&self, cell: &Cell, generation: u64, message: &str, actor: &str);
}

fn short(hash: &str) -> &str {
    &hash[..hash.len().min(12)]
}

type BootFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<Arc<Incarnation>, CallError>> + Send + 'a>,
>;

// WHY: Boxed because the event reader can restart the service and boot again.
pub fn boot<'a>(
    host: &'a impl ServiceBootHost,
    cell: &'a Arc<Cell>,
    package: &'a ServicePackage,
    actor: &'a str,
) -> BootFuture<'a> {
    Box::pin(boot_incarnation(host, cell, package, actor))
}

const SERVICE_RECOVERING: &str = "service_recovering";

async fn boot_incarnation(
    host: &impl ServiceBootHost,
    cell: &Arc<Cell>,
    package: &ServicePackage,
    actor: &str,
) -> Result<Arc<Incarnation>, CallError> {
    let (generation, cold, expected) = {
        let state = cell.state.lock().unwrap();
        (
            state
                .generation
                .max(state.recovering_generation.unwrap_or(0))
                + 1,
            state.generation == 0,
            state.recovering_generation,
        )
    };
    let relay_only = held_to_relay(host, cell).await?;
    if relay_only && package.launch.is_some() {
        return Err(CallError::new(
            "start_failed",
            "a relay-only thread's service runs its own code in the sandbox, and this one launches a program outside it",
        ));
    }
    let mut spec = LaunchSpec {
        project_id: cell.project_id.clone(),
        project_key: cell.project_key.clone(),
        owner: cell.owner.clone(),
        service: cell.service.clone(),
        generation,
        declaration: package.declaration.clone(),
        files: package.files.clone(),
        env: Vec::new(),
        native: package.launch.clone(),
        relay_only,
    };
    if cold {
        match host
            .service_host()
            .recover_cold_resident(host, &spec, expected)
            .await
        {
            Ok(Some((old_generation, reason))) => {
                let mut state = cell.state.lock().unwrap();
                state.status = ServiceState::Recovering;
                state.recovering_generation =
                    Some(old_generation.max(state.recovering_generation.unwrap_or(0)));
                state.last_error = Some(reason.clone());
                return Err(CallError::new(SERVICE_RECOVERING, reason));
            }
            Err(error) => {
                cell.state.lock().unwrap().recovering_generation = None;
                return Err(error.into_call_error());
            }
            Ok(None) => {}
        }
    }
    {
        let mut state = cell.state.lock().unwrap();
        state.generation = generation;
        if state.recovering_generation.take().is_some() {
            state.last_error = None;
        }
        if state.current.is_none() {
            state.status = ServiceState::Starting;
        }
    }
    let standing = match package.declaration.callback {
        Callback::Cairn => {
            Some(prepare_standing_run(host, cell, generation, package, &mut spec, actor).await?)
        }
        Callback::None => None,
    };

    let audience = match &standing {
        Some(standing) => standing.audience.clone(),
        None => host.inactive_callback_audience()?,
    };

    // WHY: held from this read until the process is tracked. Tightening the thread waits for it, so a
    // launch either reads the tighter setting here or is ended before the tightening returns.
    let launching = cell.launching.lock().await;
    let tightened = match relay_only {
        true => Ok(false),
        false => held_to_relay(host, cell).await,
    };
    if !matches!(tightened, Ok(false)) {
        drop(launching);
        if let Some(standing) = &standing {
            host.finalize_standing_run(&cell.project_id, &standing.run_id, "start failed")
                .await;
        }
        tightened?;
        return boot(host, cell, package, actor).await;
    }
    let process = match host.service_host().launch(host, &spec).await {
        Ok(process) => process,
        Err(error) => {
            if let Some(standing) = &standing {
                host.finalize_standing_run(&cell.project_id, &standing.run_id, "start failed")
                    .await;
            }
            let error = error.into_call_error();
            host.log_boot(cell, generation, &error.message, actor).await;
            return Err(error);
        }
    };

    let limits = package.declaration.limits;
    let (phase, mut phase_rx) = watch::channel(Phase::Booting);
    let incarnation = Arc::new(Incarnation {
        generation,
        run_id: standing.as_ref().map(|standing| standing.run_id.clone()),
        source_hash: package.source_hash.clone(),
        declaration: package.declaration.clone(),
        transport: package.declaration.transport,
        launch: package.launch.clone(),
        stdout_sink: StdMutex::new(None),
        attached: AtomicBool::new(false),
        executor: process.executor.clone(),
        relay_only,
        callback_audience: audience,
        input: process.input.clone(),
        pending: StdMutex::default(),
        phase,
        drained: AtomicBool::new(false),
        drained_notify: Notify::new(),
        gate: Arc::new(Semaphore::new(limits.concurrency as usize)),
        waiting: AtomicUsize::new(0),
        retiring: AtomicBool::new(false),
        network_ended: AtomicBool::new(false),
        started_at: Instant::now(),
    });
    cell.track(&incarnation);
    drop(launching);
    cairn_common::task::spawn(read_events(
        (*host).clone(),
        cell.clone(),
        incarnation.clone(),
        process.events,
    ));

    let outcome = match package.declaration.transport {
        Transport::Ndjson => greet(cell, &package.source_hash, &incarnation, &mut phase_rx).await,
        Transport::McpStdio | Transport::None => {
            host.probe_native_service(cell, &spec, &incarnation, &mut phase_rx)
                .await
        }
    };
    if let Err(reason) = outcome {
        incarnation.retiring.store(true, Ordering::Release);
        incarnation.input.kill().await;
        let message = format!(
            "generation {generation} (source {}) failed to start: {reason}; its stderr is in this log",
            short(&package.source_hash)
        );
        host.log_boot(cell, generation, &message, actor).await;
        if !relay_only && matches!(held_to_relay(host, cell).await, Ok(true)) {
            return boot(host, cell, package, actor).await;
        }
        return Err(CallError::new("start_failed", message));
    }
    host.log_boot(
        cell,
        generation,
        &format!(
            "started generation {generation} (source {}) on {}",
            short(&package.source_hash),
            incarnation.executor
        ),
        actor,
    )
    .await;
    if incarnation.network_ended.load(Ordering::Acquire) {
        return boot(host, cell, package, actor).await;
    }
    Ok(incarnation)
}

pub struct Standing {
    pub run_id: String,
    pub audience: LeaseAudience,
}

#[async_trait::async_trait]
pub trait ServiceRestartHost: ServiceBootHost {
    async fn service_database(
        &self,
        project_id: &str,
    ) -> Result<Arc<cairn_core_base::storage::LocalDb>, String>;
    fn service_supervisor(&self) -> &ServiceSupervisor;
    async fn read_service_package(&self, cell: &Cell) -> Result<ServicePackage, CallError>;
    fn announce_service_state(&self, cell: &Arc<Cell>);
    async fn report_service_failed(&self, cell: &Arc<Cell>, generation: u64, reason: &str);
    async fn end_service_notice_windows(&self, cell: &Cell);
    fn placement_retry_base(&self) -> Duration;
}

pub fn install(host: &impl ServiceRestartHost, cell: &Arc<Cell>, incarnation: Arc<Incarnation>) {
    let (generation, idle) = cell.install(incarnation);
    host.announce_service_state(cell);
    if let Some(idle) = idle {
        cairn_common::task::spawn(idle_watch((*host).clone(), cell.clone(), generation, idle));
    }
}

pub async fn on_exit(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    incarnation: &Arc<Incarnation>,
    code: Option<i32>,
    detail: &str,
    executor_lost: bool,
) {
    let generation = incarnation.generation;
    let (expected, code_text) = cell.observe_exit(incarnation, code, detail, executor_lost);
    if let Some(run_id) = &incarnation.run_id {
        host.finalize_standing_run(
            &cell.project_id,
            run_id,
            if expected { "stopped" } else { "crashed" },
        )
        .await;
    }
    if expected {
        host.log_boot(
            cell,
            generation,
            &format!("generation {generation} exited ({code_text})"),
            "runner",
        )
        .await;
        host.announce_service_state(cell);
        return;
    }
    crashed(
        host,
        cell,
        generation,
        &format!("generation {generation} crashed ({code_text}, {detail})"),
    )
    .await;
}

// WHY: Boxed because a failed restart can reenter crash handling.
pub fn crashed<'a>(
    host: &'a impl ServiceRestartHost,
    cell: &'a Arc<Cell>,
    generation: u64,
    what: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(record_crash(host, cell, generation, what))
}

async fn record_crash(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    generation: u64,
    what: &str,
) {
    let delay = cell.state.lock().unwrap().record_crash(generation, what);
    let status = cell.state.lock().unwrap().status;
    let text = match (delay, status) {
        (Some((delay, _)), _) => format!("{what}; restarting in {}s", delay.as_secs()),
        (None, ServiceState::Failed) => format!(
            "{what}; {CRASH_LIMIT} crashes in {} minutes, the service is failed until it is started, restarted, or its source changes",
            CRASH_WINDOW.as_secs() / 60
        ),
        (None, _) => what.to_string(),
    };
    host.log_boot(cell, generation, &text, "runner").await;
    host.announce_service_state(cell);
    if delay.is_none() && status == ServiceState::Failed {
        host.report_service_failed(cell, generation, what).await;
    }
    if let Some((delay, expected_generation)) = delay {
        let (host, cell) = ((*host).clone(), cell.clone());
        cairn_common::task::spawn(async move {
            tokio::time::sleep(delay).await;
            restart_after_backoff(&host, &cell, expected_generation).await;
        });
    }
}

async fn restart_after_backoff(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    expected_generation: u64,
) {
    let _ops = cell.ops.lock().await;
    {
        let state = cell.state.lock().unwrap();
        if !state.can_restart_after_backoff(expected_generation) {
            return;
        }
    }
    {
        let mut state = cell.state.lock().unwrap();
        state.restarts += 1;
    }
    let result = match host.read_service_package(cell).await {
        Ok(package) => boot(host, cell, &package, "runner (restart after crash)").await,
        Err(error) => Err(error),
    };
    match result {
        Ok(incarnation) => install(host, cell, incarnation),
        Err(error) if error.code == PLACEMENT_UNAVAILABLE => {
            retry_placement(host, cell, &error.message).await;
        }
        Err(error) => {
            let generation = cell.state.lock().unwrap().generation;
            crashed(
                host,
                cell,
                generation,
                &format!("restart failed: {}", error.message),
            )
            .await;
        }
    }
}

// WHY: Boxed because an unplaced retry can schedule another retry.
pub fn retry_placement<'a>(
    host: &'a impl ServiceRestartHost,
    cell: &'a Arc<Cell>,
    refusal: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let retry = cell
            .state
            .lock()
            .unwrap()
            .record_placement_refusal(refusal, host.placement_retry_base());
        let Some((delay, generation, refusals)) = retry else {
            return;
        };
        host.log_boot(
            cell,
            generation,
            &format!(
                "restart not placed ({refusal}); not counted as a crash, placing again in {}ms (refusal {refusals})",
                delay.as_millis()
            ),
            "runner",
        )
        .await;
        host.announce_service_state(cell);
        let (host, cell) = ((*host).clone(), cell.clone());
        cairn_common::task::spawn(async move {
            tokio::time::sleep(delay).await;
            restart_after_backoff(&host, &cell, generation).await;
        });
    })
}

pub async fn ensure_serving(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    actor: &str,
) -> Result<Arc<Incarnation>, CallError> {
    ensure_serving_with_timeout(host, cell, actor, None).await
}

pub async fn ensure_serving_with_timeout(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    actor: &str,
    timeout: Option<Duration>,
) -> Result<Arc<Incarnation>, CallError> {
    let started = tokio::time::Instant::now();
    let mut limit = timeout;
    let mut result = ensure_serving_once(host, cell, actor, &mut limit).await;
    if !matches!(&result, Err(error) if error.code == SERVICE_RECOVERING) {
        return result;
    }
    let deadline = started + limit.unwrap_or(Duration::ZERO);
    loop {
        let retry_at = tokio::time::Instant::now() + Duration::from_millis(250);
        tokio::time::sleep_until(retry_at.min(deadline)).await;
        if tokio::time::Instant::now() >= deadline {
            return result;
        }
        let (host, cell, actor) = ((*host).clone(), cell.clone(), actor.to_owned());
        let next = tokio::time::timeout_at(
            deadline,
            detached(async move { ensure_serving_once(&host, &cell, &actor, &mut limit).await }),
        )
        .await;
        match next {
            Ok(Err(error)) if error.code == SERVICE_RECOVERING => result = Err(error),
            Ok(result) => return result,
            Err(_) => return result,
        }
    }
}

async fn ensure_serving_once(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    actor: &str,
    limit: &mut Option<Duration>,
) -> Result<Arc<Incarnation>, CallError> {
    if let Some(incarnation) = permitted(host, cell).await? {
        return Ok(incarnation);
    }
    let _ops = cell.ops.lock().await;
    if let Some(incarnation) = permitted(host, cell).await? {
        return Ok(incarnation);
    }
    {
        let state = cell.state.lock().unwrap();
        if state.sticky_stop {
            return Err(CallError::new(
                "service_stopped",
                format!(
                    "service `{}` is stopped; start or restart it first",
                    cell.service
                ),
            ));
        }
        match state.status {
            ServiceState::Failed => {
                return Err(CallError::new(
                    "service_failed",
                    format!(
                        "service `{}` is failed: {}; start or restart it, or change its source",
                        cell.service,
                        state
                            .last_error
                            .as_deref()
                            .unwrap_or("it crashed repeatedly")
                    ),
                ));
            }
            ServiceState::Backoff => {
                let wait = state
                    .backoff_until
                    .map(|until| until.saturating_duration_since(Instant::now()).as_secs())
                    .unwrap_or(0);
                return Err(CallError::new(
                    "service_restarting",
                    format!("service `{}` crashed and restarts in {wait}s", cell.service),
                ));
            }
            _ => {}
        }
    }
    let package = host.read_service_package(cell).await?;
    let max = Duration::from_secs(package.declaration.limits.call_timeout_seconds as u64);
    *limit = Some(limit.map_or(max, |limit| limit.min(max)));
    match boot(host, cell, &package, actor).await {
        Ok(incarnation) => {
            install(host, cell, incarnation.clone());
            Ok(incarnation)
        }
        Err(error) if error.code == SERVICE_RECOVERING => {
            host.announce_service_state(cell);
            Err(error)
        }
        Err(error) => {
            let mut state = cell.state.lock().unwrap();
            if state.current.is_none() {
                state.status = ServiceState::Stopped;
            }
            state.last_error = Some(error.message.clone());
            Err(error)
        }
    }
}

// WHY: The caller holds `cell.ops` across boot and the serving-generation swap.
pub async fn replace(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    package: &ServicePackage,
    actor: &str,
) -> Result<(), CallError> {
    let old = cell.state.lock().unwrap().current.clone();
    match boot(host, cell, package, actor).await {
        Ok(incarnation) => {
            let generation = incarnation.generation;
            install(host, cell, incarnation);
            if let Some(old) = old {
                host.log_boot(
                    cell,
                    generation,
                    &format!(
                        "generation {generation} is serving; draining generation {}",
                        old.generation
                    ),
                    actor,
                )
                .await;
                cairn_common::task::spawn(retire(old));
            }
            Ok(())
        }
        Err(error) if error.code == SERVICE_RECOVERING => {
            host.announce_service_state(cell);
            Err(error)
        }
        Err(error) => {
            let mut state = cell.state.lock().unwrap();
            if state.current.is_some() {
                state.status = ServiceState::UpdateFailed;
            } else {
                state.status = ServiceState::Stopped;
            }
            state.last_error = Some(error.message.clone());
            state.last_source_hash = Some(package.source_hash.clone());
            Err(error)
        }
    }
}

pub async fn start_attached(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    actor: &str,
) -> Result<(), CallError> {
    host.end_service_notice_windows(cell).await;
    {
        let mut state = cell.state.lock().unwrap();
        state.sticky_stop = false;
        state.crashes.clear();
        state.placement_refusals = 0;
        if matches!(state.status, ServiceState::Failed | ServiceState::Backoff) {
            state.status = ServiceState::Stopped;
        }
    }
    ensure_serving(host, cell, actor).await.map(|_| ())
}

pub async fn stop_attached(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    actor: &str,
) -> Result<(), CallError> {
    stop_matching_attachment(host, cell, actor, |_| true).await
}

pub async fn stop_on_workspace_executor(host: &impl ServiceRestartHost, executor_id: &str) -> bool {
    let cells: Vec<_> = host
        .service_supervisor()
        .cells
        .lock()
        .unwrap()
        .values()
        .cloned()
        .collect();
    let stops = cells.iter().map(|cell| {
        stop_matching_attachment(host, cell, "workspace teardown", |current| {
            let Some(current) = current else {
                return false;
            };
            match &current.callback_audience {
                LeaseAudience::Executor { executor_id: bound } => bound == executor_id,
                _ => {
                    executor_id == cairn_config::fleet::COLOCATED_EXECUTOR_ID
                        && current.executor == cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME
                }
            }
        })
    });
    futures_util::future::join_all(stops)
        .await
        .into_iter()
        .all(|result| result.is_ok())
}

async fn stop_matching_attachment(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    actor: &str,
    matches: impl FnOnce(Option<&Incarnation>) -> bool + Send,
) -> Result<(), CallError> {
    let _ops = cell.ops.lock().await;
    let current = {
        let mut state = cell.state.lock().unwrap();
        if !matches(state.current.as_deref()) {
            return Ok(());
        }
        state.sticky_stop = true;
        state.status = ServiceState::Stopped;
        state.backoff_until = None;
        state.current.take()
    };
    let generation = current.as_ref().map_or(0, |i| i.generation);
    cell.state.lock().unwrap().recovering_generation = None;
    host.end_service_notice_windows(cell).await;
    host.log_boot(cell, generation, "stopped", actor).await;
    if let Some(current) = current {
        retire(current).await;
    }
    host.service_host()
        .release(&cell.project_id, &cell.owner, &cell.service)
        .await;
    Ok(())
}

pub async fn restart_attached(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
    actor: &str,
) -> Result<(), CallError> {
    host.end_service_notice_windows(cell).await;
    let _ops = cell.ops.lock().await;
    {
        let mut state = cell.state.lock().unwrap();
        state.sticky_stop = false;
        state.crashes.clear();
        state.placement_refusals = 0;
    }
    let package = host.read_service_package(cell).await?;
    replace(host, cell, &package, actor).await
}

async fn prepare_standing_run(
    host: &impl ServiceBootHost,
    cell: &Cell,
    generation: u64,
    package: &ServicePackage,
    spec: &mut LaunchSpec,
    actor: &str,
) -> Result<Standing, CallError> {
    let run_id = host.mint_standing_run(cell).await?;
    let home = cell.home();
    // WHY: Placement must establish the callback audience before a bearer is issued.
    let callback = match host.service_host().callback(host, spec).await {
        Ok(callback) => callback,
        Err(error) => {
            host.finalize_standing_run(&cell.project_id, &run_id, "start failed")
                .await;
            let error = error.into_call_error();
            host.log_boot(cell, generation, &error.message, actor).await;
            return Err(error);
        }
    };
    let (audience, token) = match host.standing_credential(&run_id, &home, &callback) {
        Ok(credential) => credential,
        Err(error) => {
            host.finalize_standing_run(&cell.project_id, &run_id, "start failed")
                .await;
            return Err(error);
        }
    };
    host.register_standing_run(cell, generation, &run_id, package.lease_service_id.clone())
        .await;
    let mut env: Vec<(String, String)> = package
        .declaration
        .env
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    env.extend([
        ("CAIRN_RUN_ID".to_string(), run_id.clone()),
        ("CAIRN_MCP_SECRET".to_string(), token),
        (
            "CAIRN_ENV".to_string(),
            cairn_common::paths::env_str().to_string(),
        ),
        ("CAIRN_SERVICE".to_string(), cell.service.clone()),
    ]);
    if let super::types::ResidentCallback::Direct { url } = &callback {
        env.push(("CAIRN_CALLBACK_URL".to_string(), url.clone()));
    }
    spec.env = env;
    Ok(Standing { run_id, audience })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deleted {
    pub stopped_generation: Option<u64>,
    pub rows: super::rows::DeletedRows,
}

async fn delete_thread_service(
    host: &(impl ServiceRestartHost + super::schedule::ScheduleHost),
    db: &cairn_core_base::storage::LocalDb,
    cell: &Arc<Cell>,
    thread_id: &str,
    home: &cairn_uri::ThreadHome,
    actor: &str,
) -> Result<Deleted, CallError> {
    let _ops = cell.ops.lock().await;
    let rows =
        super::rows::delete_thread_service_rows(db, &cell.project_id, thread_id, &cell.service)
            .await
            .map_err(|error| CallError::new("service_unavailable", error))?;
    if rows.versions == 0 {
        return Err(CallError::new(
            "unknown_service",
            format!(
                "thread {} has written no service `{}` ({})",
                home.path(),
                cell.service,
                cell.home()
            ),
        ));
    }
    let current = {
        let mut state = cell.state.lock().unwrap();
        cell.deleted_through
            .store(state.generation, Ordering::Release);
        state.sticky_stop = true;
        state.status = ServiceState::Stopped;
        state.backoff_until = None;
        state.current.take()
    };
    super::schedule::wake_schedule(host.clone(), cell);
    let stopped_generation = current.as_ref().map(|current| current.generation);
    if let Some(current) = current {
        retire(current).await;
    }
    host.service_host()
        .release(&cell.project_id, &cell.owner, &cell.service)
        .await;
    cell.placement_retries.lock().unwrap().clear();
    {
        let mut state = cell.state.lock().unwrap();
        let generation = state.generation;
        *state = super::state::CellState {
            generation,
            ..super::state::CellState::default()
        };
    }
    tracing::info!(service = %cell.service, actor, "deleted a thread's service");
    Ok(Deleted {
        stopped_generation,
        rows,
    })
}

pub async fn detached<T: Send + 'static>(
    work: impl std::future::Future<Output = Result<T, CallError>> + Send + 'static,
) -> Result<T, CallError> {
    cairn_common::task::spawn(work)
        .await
        .unwrap_or_else(|error| {
            Err(CallError::new(
                "service_unavailable",
                format!("the service task failed: {error}"),
            ))
        })
}

pub async fn start(
    host: &impl ServiceRestartHost,
    target: &ServiceRef,
    actor: &str,
) -> Result<(), CallError> {
    let (host, target, actor) = (host.clone(), target.clone(), actor.to_string());
    detached(
        async move { start_attached(&host, &target.cell(host.service_supervisor()), &actor).await },
    )
    .await
}

pub async fn stop(
    host: &impl ServiceRestartHost,
    target: &ServiceRef,
    actor: &str,
) -> Result<(), CallError> {
    let (host, target, actor) = (host.clone(), target.clone(), actor.to_string());
    detached(
        async move { stop_attached(&host, &target.cell(host.service_supervisor()), &actor).await },
    )
    .await
}

pub async fn restart(
    host: &impl ServiceRestartHost,
    target: &ServiceRef,
    actor: &str,
) -> Result<(), CallError> {
    let (host, target, actor) = (host.clone(), target.clone(), actor.to_string());
    detached(async move {
        restart_attached(&host, &target.cell(host.service_supervisor()), &actor).await
    })
    .await
}

pub async fn delete(
    host: &(impl ServiceRestartHost + super::schedule::ScheduleHost),
    target: &ServiceRef,
    actor: &str,
) -> Result<Deleted, CallError> {
    let (host, target, actor) = (host.clone(), target.clone(), actor.to_string());
    detached(async move { delete_attached(&host, &target, &actor).await }).await
}

async fn delete_attached(
    host: &(impl ServiceRestartHost + super::schedule::ScheduleHost),
    target: &ServiceRef,
    actor: &str,
) -> Result<Deleted, CallError> {
    let ServiceOwner::Thread {
        id: thread_id,
        home,
    } = &target.owner
    else {
        return Err(CallError::new(
            "not_deletable",
            "only a thread's service is deleted here; a project's is removed by a commit that \
             deletes its directory under .cairn/services/",
        ));
    };
    let db = host
        .service_database(&target.project_id)
        .await
        .map_err(|error| CallError::new("service_unavailable", error))?;
    let cell = target.cell(host.service_supervisor());
    delete_thread_service(host, &db, &cell, thread_id, home, actor).await
}
