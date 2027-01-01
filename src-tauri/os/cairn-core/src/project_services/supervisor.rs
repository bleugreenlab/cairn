use async_trait::async_trait;
use serde_json::{json, Value};
#[cfg(any(test, feature = "test-utils"))]
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::Mutex as StdMutex;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::RwLock;
use std::time::Duration;
#[cfg(any(test, feature = "test-utils"))]
use tokio::sync::mpsc;
use tokio::sync::watch;

use crate::orchestrator::Orchestrator;
use cairn_fleet::project_services::boot::{on_exit, ServiceBootHost, ServiceRestartHost};
use cairn_fleet::project_services::calls::{
    call_detached, CallDelegation, CallTouched, ServiceCallHost,
};
use cairn_fleet::project_services::declaration::{ServicePackage, ServiceSource};
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::project_services::host::{LeaseLaunchHost, ServiceHost};
use cairn_fleet::project_services::log::{LogEntry, LogKind};
use cairn_fleet::project_services::rows;
use cairn_fleet::project_services::runs::{ServiceRun, ServiceRunRole};
use cairn_fleet::project_services::schedule;
use cairn_fleet::project_services::sources::ServiceSourceHost;
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::project_services::sources::{OwnerSources, SourceProvider};
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::project_services::state::ServiceRef;
use cairn_fleet::project_services::state::{Cell, Incarnation, Phase, ServiceSupervisor};
use cairn_fleet::project_services::state::{CRASH_LIMIT, CRASH_WINDOW};
use cairn_fleet::project_services::types::{
    CallBatch, CallError, CallOutcome, CallRequest, LaunchSpec, MachineView,
};
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::project_services::types::{HostEvent, HostInput, HostProcess, ProbeOutput};
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::project_services::types::{LaunchError, ServiceStatus};
use cairn_fleet::project_services::ServiceOwner;

const PLACEMENT_RETRY_BASE: Duration = if cfg!(any(test, feature = "test-utils")) {
    Duration::from_millis(20)
} else {
    Duration::from_secs(1)
};
// WHY: the deadline runs on this runtime's timers, which a starved orchestrator fires late, while
// the bearer's expiry is judged by the wall clock; an expiry any nearer refuses a live call's
// writes before `end_run` revokes its bearer.
#[doc(hidden)]
pub const BEARER_BACKSTOP: Duration = Duration::from_secs(10 * 60);
const MAX_ERROR_BYTES: usize = 4 * 1024;
#[async_trait]
impl ServiceSourceHost for Orchestrator {
    fn config_dir(&self) -> &std::path::Path {
        &self.config_dir
    }

    async fn open_project_source(
        &self,
        project_id: &str,
    ) -> Result<Arc<dyn ServiceSource>, String> {
        let db = cairn_core_base::routing::owning_db_for_project(&self.db, project_id)
            .await
            .map_err(|error| error.to_string())?;
        let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            &db,
            &self.config_dir,
            project_id,
        )
        .await?;
        if let Some(snapshot) = context.workspace {
            let repo = snapshot.repo_path().to_path_buf();
            let sha = snapshot.sha().to_string();
            let source = tokio::task::spawn_blocking(move || {
                cairn_fleet::project_services::declaration::WorkspaceSource::at_commit(repo, sha)
            })
            .await
            .map_err(|error| error.to_string())??;
            Ok(Arc::new(source))
        } else {
            let source = crate::project_services::resolve_base_tip(self, project_id).await?;
            Ok(Arc::new(source))
        }
    }

    async fn open_thread_source(
        &self,
        project_id: &str,
        owner: &ServiceOwner,
    ) -> Result<Arc<dyn ServiceSource>, String> {
        let db = cairn_core_base::routing::owning_db_for_project(&self.db, project_id)
            .await
            .map_err(|error| error.to_string())?;
        let key = project_key(self, project_id).await?;
        let source = super::thread_store::ThreadSource::load(&db, &key, owner).await?;
        Ok(Arc::new(source))
    }

    fn open_pack_source(
        &self,
        packs: Vec<(String, Arc<dyn ServiceSource>)>,
        pack: &str,
        machine: &str,
    ) -> Result<Arc<dyn ServiceSource>, String> {
        machine::open_source(self, packs, pack, machine)
    }
}

#[doc(hidden)]
pub fn supervisor(orch: &Orchestrator) -> &ServiceSupervisor {
    &orch.project_services.supervisor
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

async fn log(
    orch: &Orchestrator,
    cell: &Cell,
    generation: u64,
    kind: LogKind,
    text: &str,
    detail: Value,
) {
    if generation != 0 && generation <= cell.deleted_through.load(Ordering::Acquire) {
        return;
    }
    let Ok(db) = cell_db(orch, &cell.project_id).await else {
        return;
    };
    let policy = cairn_core_base::security::sanitize::redaction_policy(&orch.config_dir);
    let entry = LogEntry {
        project_id: &cell.project_id,
        owner_thread: cell.owner.key(),
        service: &cell.service,
        generation,
        kind,
        text,
        detail,
    };
    if let Err(error) = cairn_fleet::project_services::log::record(&db, &policy, &entry).await {
        tracing::warn!(%error, service = %cell.service, "could not write a service log row");
    }
}

async fn cell_db(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<Arc<cairn_core_base::storage::LocalDb>, String> {
    if project_id.is_empty() {
        return Ok(orch.db.local.clone());
    }
    cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())
}

async fn lifecycle(orch: &Orchestrator, cell: &Cell, generation: u64, text: &str, actor: &str) {
    log(
        orch,
        cell,
        generation,
        LogKind::Lifecycle,
        text,
        json!({ "actor": actor }),
    )
    .await;
}

fn mint_bearer(
    orch: &Orchestrator,
    run_id: &str,
    home: &str,
    lifetime: Option<Duration>,
    audience: &cairn_common::security::LeaseAudience,
) -> Result<crate::callback::run_bearer::RunBearer, CallError> {
    let minted = match lifetime {
        Some(lifetime) => orch
            .run_bearers
            .mint_expiring(run_id, home, audience.clone(), lifetime),
        None => orch.run_bearers.mint(run_id, home, audience.clone()),
    };
    minted.map_err(|error| CallError::new("start_failed", error.to_string()))
}

async fn end_run(orch: &Orchestrator, project_id: &str, run_id: &str, reason: &str) {
    orch.run_bearers.revoke_run(run_id, reason);
    // WHY: stopped after the bearer is revoked, so nothing it does from here reaches Cairn, and
    // before the row is final, so it settles as the call's own rather than running to its own item
    // timeout.
    let stopped = orch.project_services.runs.stop_batches(orch, run_id);
    if stopped > 0 {
        tracing::info!(
            run_id,
            stopped,
            reason,
            "stopped a service call's in-flight batches"
        );
    }
    let finalized =
        match cairn_core_base::routing::owning_db_for_project(&orch.db, project_id).await {
            Ok(db) => rows::finalize_run(&db, run_id, reason).await,
            Err(error) => Err(error.to_string()),
        };
    match finalized {
        // WHY: forgotten only once its row is final, so nothing between the two can reach a
        // handler as an ordinary run.
        Ok(()) => {
            orch.project_services.runs.remove(run_id);
        }
        Err(error) => {
            tracing::warn!(%error, run_id, "could not finalize a service run; it stays refused");
            if let Some(mut run) = orch.project_services.runs.get(run_id) {
                run.role = ServiceRunRole::Delegated {
                    caller_kind: cairn_fleet::project_services::protocol::CallerKind::Agent,
                    acting_for: run.home(),
                    scope: cairn_fleet::project_services::runs::DelegatedScope::Empty {
                        reason: format!("this run has ended ({reason})"),
                    },
                };
                orch.project_services.runs.insert(run_id, run);
            }
        }
    }
}

async fn default_branch(orch: &Orchestrator, project_id: &str) -> String {
    match cairn_core_base::routing::owning_db_for_project(&orch.db, project_id).await {
        Ok(db) => crate::orchestrator::base_advance::load_project_default_branch(
            &db,
            &orch.config_dir,
            project_id,
        )
        .await
        .ok()
        .flatten()
        .filter(|branch| !branch.is_empty())
        .unwrap_or_else(|| "main".to_string()),
        Err(_) => "main".to_string(),
    }
}

async fn read_package(orch: &Orchestrator, cell: &Cell) -> Result<ServicePackage, CallError> {
    let source = supervisor(orch)
        .sources()
        .open(orch, &cell.project_id, &cell.owner)
        .await
        .map_err(|error| CallError::new("start_failed", error))?;
    let service = cell.service.clone();
    let package = tokio::task::spawn_blocking(move || source.package(&service))
        .await
        .map_err(|error| CallError::new("start_failed", error.to_string()))?
        .map_err(|error| CallError::new("start_failed", error))?;
    package.ok_or_else(|| {
        let message = match &cell.owner {
            ServiceOwner::Project => format!(
                "project {} declares no service `{}` at its base tip",
                cell.project_key, cell.service
            ),
            ServiceOwner::Thread { home, .. } => format!(
                "thread {} has written no service `{}` ({})",
                home.path(),
                cell.service,
                cell.home()
            ),
            ServiceOwner::Pack { pack, machine, .. } => {
                format!("{pack}/{} is not selected on {machine}", cell.service)
            }
        };
        CallError::new("unknown_service", message)
    })
}

#[async_trait]
impl ServiceBootHost for Orchestrator {
    async fn thread_is_relay_only(&self, thread_id: &str) -> Result<bool, String> {
        crate::threads::thread_network(self, thread_id)
            .await
            .map(|network| network == cairn_domain::AgentNetwork::RelayOnly)
    }

    async fn mint_standing_run(&self, cell: &Cell) -> Result<String, CallError> {
        let db = cell_db(self, &cell.project_id)
            .await
            .map_err(|error| CallError::new("start_failed", error))?;
        let job_id = rows::ensure_service_job(&db, &cell.project_id, &cell.owner, &cell.service)
            .await
            .map_err(|error| CallError::new("start_failed", error))?;
        let run_id = super::mint_service_run(&db, &cell.project_id, &job_id)
            .await
            .map_err(|error| CallError::new("start_failed", error))?;
        Ok(run_id)
    }

    fn standing_credential(
        &self,
        run_id: &str,
        home: &str,
        callback: &cairn_fleet::project_services::types::ResidentCallback,
    ) -> Result<(cairn_common::security::LeaseAudience, String), CallError> {
        let audience = crate::fleet::residency::resident_callback_audience(callback)
            .map_err(|error| CallError::new("start_failed", error))?;
        let bearer = mint_bearer(self, run_id, home, None, &audience)?;
        let token = crate::callback::run_bearer::service_credential(&bearer, &audience)
            .map_err(|error| CallError::new("start_failed", error))?;
        Ok((audience, token))
    }

    async fn register_standing_run(
        &self,
        cell: &Cell,
        generation: u64,
        run_id: &str,
        lease_service_id: Option<String>,
    ) {
        self.project_services.runs.insert(
            run_id,
            ServiceRun {
                project_id: cell.project_id.clone(),
                project_key: cell.project_key.clone(),
                owner: cell.owner.clone(),
                service: cell.service.clone(),
                generation,
                default_branch: default_branch(self, &cell.project_id).await,
                lease_service_id,
                role: ServiceRunRole::Standing,
            },
        );
    }

    async fn finalize_standing_run(&self, project_id: &str, run_id: &str, reason: &str) {
        end_run(self, project_id, run_id, reason).await;
    }

    fn inactive_callback_audience(
        &self,
    ) -> Result<cairn_common::security::LeaseAudience, CallError> {
        crate::callback::run_bearer::audience_for_url(
            &crate::fleet::residency::runner_callback_url(self),
        )
        .map_err(|error| CallError::new("start_failed", error))
    }

    async fn probe_native_service(
        &self,
        cell: &Arc<Cell>,
        spec: &LaunchSpec,
        incarnation: &Incarnation,
        phase_rx: &mut watch::Receiver<Phase>,
    ) -> Result<(), String> {
        cairn_fleet::project_services::machine::first_probe(self, cell, spec, incarnation, phase_rx)
            .await
    }

    async fn log_boot(&self, cell: &Cell, generation: u64, message: &str, actor: &str) {
        lifecycle(self, cell, generation, message, actor).await;
    }
}

#[async_trait]
impl cairn_fleet::project_services::calls::IdleStopHost for Orchestrator {
    async fn log_idle_stop(&self, cell: &Cell, generation: u64, idle: Duration) {
        lifecycle(
            self,
            cell,
            generation,
            &format!(
                "no call for {}; stopped generation {generation} (the next call or scheduled tick starts it)",
                schedule::every_text(idle.as_millis() as i64)
            ),
            "runner (idle stop)",
        )
        .await;
    }

    fn service_host(&self) -> Arc<dyn cairn_fleet::project_services::host::ServiceHost> {
        supervisor(self).host()
    }
}

#[async_trait]
impl cairn_fleet::project_services::calls::IncarnationEventHost for Orchestrator {
    async fn log_service_event(
        &self,
        cell: &Cell,
        generation: u64,
        kind: LogKind,
        text: &str,
        meta: Value,
    ) {
        log(self, cell, generation, kind, text, meta).await;
    }

    async fn incarnation_machine_lost(
        &self,
        cell: &Arc<Cell>,
        incarnation: &Incarnation,
        executor_id: &str,
    ) {
        notify_lost_always_on_machine(self, cell, incarnation, executor_id).await;
    }

    async fn incarnation_exited(
        &self,
        cell: &Arc<Cell>,
        incarnation: &Arc<Incarnation>,
        code: Option<i32>,
        detail: &str,
        executor_lost: bool,
    ) {
        on_exit(self, cell, incarnation, code, detail, executor_lost).await;
    }
}

fn machine_loss_notice(service: &str, machine: &str, home: &str, named: bool) -> String {
    let next = if named {
        "Its declaration names that machine, so the service waits for it to come back."
    } else {
        "The runner places the service again on the next machine placement prefers: another \
         services-only machine if one is up, otherwise this runner's own."
    };
    format!(
        "Service `{service}` lost its machine: {machine} runs services only and is expected to \
         be always on, and it has not answered for the whole executor grace. {next} \
         {home}/status says where it is. This is the only notice for this loss."
    )
}

async fn notify_lost_always_on_machine(
    orch: &Orchestrator,
    cell: &Arc<Cell>,
    incarnation: &Incarnation,
    executor_id: &str,
) {
    if orch.fleet.machine_role(executor_id)
        != cairn_common::executor_protocol::MachineRole::ServicesOnly
    {
        return;
    }
    let home = cell.home();
    let named = matches!(cell.owner, ServiceOwner::Pack { .. })
        || incarnation
            .declaration
            .executor
            .as_ref()
            .is_some_and(|selector| selector.name.is_some());
    let content = machine_loss_notice(&cell.service, &incarnation.executor, &home, named);
    lifecycle(orch, cell, incarnation.generation, &content, "fleet").await;
    let key = format!(
        "service-executor-lost:{home}:{executor_id}:{}",
        incarnation
            .run_id
            .clone()
            .unwrap_or_else(|| incarnation.generation.to_string())
    );
    if let Err(error) = super::notify_owner(orch, &orch.db.local, &cell.owner, &key, &content).await
    {
        tracing::warn!(%error, service = %cell.service, "could not send a lost-machine notice");
    }
}

#[async_trait]
impl ServiceRestartHost for Orchestrator {
    async fn service_database(
        &self,
        project_id: &str,
    ) -> Result<Arc<cairn_core_base::storage::LocalDb>, String> {
        cell_db(self, project_id).await
    }

    fn service_supervisor(&self) -> &ServiceSupervisor {
        supervisor(self)
    }

    async fn read_service_package(&self, cell: &Cell) -> Result<ServicePackage, CallError> {
        read_package(self, cell).await
    }

    fn announce_service_state(&self, cell: &Arc<Cell>) {
        cairn_fleet::project_services::machine::announce_state(self, cell);
    }

    async fn report_service_failed(&self, cell: &Arc<Cell>, generation: u64, reason: &str) {
        notify_failed(self, cell, generation, reason).await;
    }

    async fn end_service_notice_windows(&self, cell: &Cell) {
        end_notice_windows(self, cell).await;
    }

    fn placement_retry_base(&self) -> Duration {
        PLACEMENT_RETRY_BASE
    }
}

fn failed_notice(service: &str, home: &str, what: &str) -> String {
    format!(
        "Service `{service}` is failed: it crashed {CRASH_LIMIT} times in {} minutes, most recently: \
         {what}. It stays failed, and its schedule does not run, until it is started, restarted, \
         or its source changes; nothing restarts it automatically. {home}/status and {home}/log \
         say more.",
        CRASH_WINDOW.as_secs() / 60
    )
}

async fn notify_failed(orch: &Orchestrator, cell: &Arc<Cell>, generation: u64, what: &str) {
    let home = cell.home();
    let content = failed_notice(&cell.service, &home, what);
    let key = format!("service-failed:{home}:{generation}:{}", now_ms());
    if let Err(error) = super::notify_owner(orch, &orch.db.local, &cell.owner, &key, &content).await
    {
        tracing::warn!(%error, service = %cell.service, "could not send a failed-service notice");
    }
}

async fn project_key(orch: &Orchestrator, project_id: &str) -> Result<String, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    db.query_opt_text(
        "SELECT key FROM projects WHERE id = ?1",
        cairn_db::turso::params![project_id],
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("project {project_id} not found"))
}

async fn end_notice_windows(orch: &Orchestrator, cell: &Cell) {
    let ended = match cell_db(orch, &cell.project_id).await {
        Ok(db) => {
            schedule::end_notice_windows(&db, &cell.project_id, &cell.owner, &cell.service).await
        }
        Err(error) => Err(error),
    };
    if let Err(error) = ended {
        tracing::warn!(%error, service = %cell.service, "could not end a schedule's quiet window");
    }
}

#[async_trait]
impl cairn_fleet::project_services::sources::ApplySourceHost for Orchestrator {
    async fn project_service_key(&self, project_id: &str) -> Result<String, String> {
        project_key(self, project_id).await
    }
}

#[doc(hidden)]
pub async fn apply_source(
    orch: &Orchestrator,
    project_id: &str,
    owner: &ServiceOwner,
    reason: &str,
    deploy: Option<&str>,
) {
    cairn_fleet::project_services::sources::apply(
        orch,
        supervisor(orch),
        project_id,
        owner,
        reason,
        deploy,
    )
    .await;
}

#[async_trait]
impl schedule::ScheduleHost for Orchestrator {
    async fn project_schedule_db(
        &self,
        project_id: &str,
    ) -> Result<Arc<cairn_core_base::storage::LocalDb>, String> {
        cairn_core_base::routing::owning_db_for_project(&self.db, project_id)
            .await
            .map_err(|error| error.to_string())
    }

    fn project_services_current(&self) -> bool {
        supervisor(self).projects_current.load(Ordering::Acquire)
    }

    async fn invoke_scheduled_service(&self, request: CallRequest) -> Result<Value, CallError> {
        call(self, request).await
    }

    async fn log_scheduled_service(&self, cell: &Cell, generation: u64, text: &str) {
        lifecycle(self, cell, generation, text, "schedule").await;
    }

    async fn notify_schedule_owner(
        &self,
        db: &cairn_core_base::storage::LocalDb,
        owner: &ServiceOwner,
        key: &str,
        content: &str,
    ) -> Result<(), String> {
        super::notify_owner(self, db, owner, key, content).await
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn run_due(orch: &Orchestrator, target: &ServiceRef, now: i64) -> usize {
    let cell = target.cell(supervisor(orch));
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &cell.project_id)
        .await
        .unwrap();
    let rows = schedule::list(&db, &cell.project_id, &cell.owner, &cell.service)
        .await
        .unwrap();
    schedule::fire_due(orch, &cell, &rows, now).await
}

pub async fn declarations(
    orch: &Orchestrator,
    project_id: &str,
    owner: &ServiceOwner,
) -> Result<
    (
        String,
        Vec<cairn_fleet::project_services::declaration::ServiceListing>,
    ),
    String,
> {
    let source = supervisor(orch)
        .sources()
        .open(orch, project_id, owner)
        .await?;
    tokio::task::spawn_blocking(move || {
        let revision = source.revision().to_string();
        source.list().map(|listings| (revision, listings))
    })
    .await
    .map_err(|error| error.to_string())?
}

pub fn note_config_commit(orch: &Orchestrator, project_id: &str) {
    let (orch, project_id) = (orch.clone(), project_id.to_string());
    cairn_common::task::spawn(async move {
        apply_source(
            &orch,
            &project_id,
            &ServiceOwner::Project,
            "config commit",
            None,
        )
        .await;
    });
}

pub(crate) fn note_base_advance(orch: &Orchestrator, project_id: &str) {
    let (orch, project_id) = (orch.clone(), project_id.to_string());
    cairn_common::task::spawn(async move {
        apply_source(
            &orch,
            &project_id,
            &ServiceOwner::Project,
            "base advance",
            None,
        )
        .await;
    });
}

#[async_trait]
impl cairn_fleet::project_services::sources::ServiceStartupHost for Orchestrator {
    fn local_service_database(&self) -> &cairn_core_base::storage::LocalDb {
        &self.db.local
    }

    async fn service_projects(&self) -> Vec<(String, String)> {
        project_repositories(self).await
    }

    async fn thread_service_owners(&self) -> Result<Vec<(String, ServiceOwner)>, String> {
        super::thread_store::owners(&self.db.local).await
    }

    async fn project_service_source_ready(
        &self,
        project_id: &str,
        repo_path: &str,
    ) -> Result<bool, String> {
        let db = cairn_core_base::routing::owning_db_for_project(&self.db, project_id)
            .await
            .map_err(|error| error.to_string())?;
        let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            &db,
            &self.config_dir,
            project_id,
        )
        .await?;
        Ok(context.is_workspace() || tokio::fs::try_exists(repo_path).await.unwrap_or(false))
    }
}

async fn project_repositories(orch: &Orchestrator) -> Vec<(String, String)> {
    orch.db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, repo_path FROM projects
                         WHERE repo_path IS NOT NULL AND repo_path <> ''",
                        (),
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((
                        cairn_core_base::storage::RowExt::text(&row, 0)?,
                        cairn_core_base::storage::RowExt::text(&row, 1)?,
                    ));
                }
                Ok(out)
            })
        })
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "could not list projects for services");
            Vec::new()
        })
}

pub async fn call(orch: &Orchestrator, request: CallRequest) -> Result<Value, CallError> {
    call_recording(orch, request).await.result
}

pub async fn call_recording(orch: &Orchestrator, request: CallRequest) -> CallOutcome {
    let mut outcome = call_detached(orch, request).await;
    outcome.result = outcome.result.map_err(|error| sanitized(orch, error));
    outcome
}

fn sanitized(orch: &Orchestrator, error: CallError) -> CallError {
    let policy = cairn_core_base::security::sanitize::redaction_policy(&orch.config_dir);
    let mut sanitizer = crate::security::Sanitizer::structural(&policy);
    let (mut code, mut message) = (error.code, error.message);
    sanitizer.text_in_place(&mut code);
    sanitizer.text_in_place(&mut message);
    code.truncate(64.min(code.len()));
    while !code.is_char_boundary(code.len()) {
        code.pop();
    }
    if message.len() > MAX_ERROR_BYTES {
        let mut end = MAX_ERROR_BYTES;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
        message.push_str("… (truncated)");
    }
    CallError { code, message }
}

type Delegation = CallDelegation<crate::callback::run_bearer::RunBearer>;

#[async_trait]
impl ServiceCallHost for Orchestrator {
    type Credential = crate::callback::run_bearer::RunBearer;

    async fn delegate_service_call(
        &self,
        cell: &Arc<Cell>,
        request: &CallRequest,
        generation: u64,
        timeout: Duration,
        audience: &cairn_common::security::LeaseAudience,
    ) -> Result<Delegation, CallError> {
        delegate(self, cell, request, generation, timeout, audience).await
    }

    fn rebind_service_credential(
        &self,
        cell: &Cell,
        run_id: &str,
        remaining: Duration,
        audience: &cairn_common::security::LeaseAudience,
    ) -> Result<Self::Credential, CallError> {
        mint_bearer(
            self,
            run_id,
            &cell.home(),
            Some(remaining + BEARER_BACKSTOP),
            audience,
        )
    }

    fn present_service_credential(
        &self,
        credential: &Self::Credential,
        audience: &cairn_common::security::LeaseAudience,
    ) -> Result<String, String> {
        crate::callback::run_bearer::service_credential(credential, audience)
    }

    async fn finish_delegated_call(
        &self,
        cell: &Cell,
        run_id: &str,
    ) -> (Option<String>, CallTouched) {
        end_run(self, &cell.project_id, run_id, "call ended").await;
        let prompt = self.project_services.runs.take_prompt_refusal(run_id);
        let touched = CallTouched {
            writes: self.project_services.runs.take_writes(run_id),
            batches: self
                .project_services
                .runs
                .take_batches(run_id)
                .into_iter()
                .map(|(request, refusal)| CallBatch {
                    request,
                    run: run_id.to_owned(),
                    refusal,
                })
                .collect(),
        };
        (prompt, touched)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn forced_first_pick(&self, cell: &Cell) -> Option<Arc<Incarnation>> {
        cell.force_first_pick.lock().unwrap().take()
    }
}

async fn delegate(
    orch: &Orchestrator,
    cell: &Arc<Cell>,
    request: &CallRequest,
    generation: u64,
    timeout: Duration,
    audience: &cairn_common::security::LeaseAudience,
) -> Result<Delegation, CallError> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &cell.project_id)
        .await
        .map_err(|error| CallError::new("service_unavailable", error.to_string()))?;
    let job_id = rows::ensure_service_job(&db, &cell.project_id, &cell.owner, &cell.service)
        .await
        .map_err(|error| CallError::new("service_unavailable", error))?;
    let run_id = super::mint_service_run(&db, &cell.project_id, &job_id)
        .await
        .map_err(|error| CallError::new("service_unavailable", error))?;
    let home = cell.home();
    let bearer = match mint_bearer(
        orch,
        &run_id,
        &home,
        Some(timeout + BEARER_BACKSTOP),
        audience,
    ) {
        Ok(bearer) => bearer,
        Err(error) => {
            end_run(orch, &cell.project_id, &run_id, "call ended").await;
            return Err(CallError::new("service_unavailable", error.message));
        }
    };
    orch.project_services.runs.insert(
        &run_id,
        ServiceRun {
            project_id: cell.project_id.clone(),
            project_key: cell.project_key.clone(),
            owner: cell.owner.clone(),
            service: cell.service.clone(),
            generation,
            default_branch: default_branch(orch, &cell.project_id).await,
            lease_service_id: None,
            role: ServiceRunRole::Delegated {
                caller_kind: request.caller.kind,
                acting_for: request.caller.acting_for.clone(),
                scope: cairn_fleet::project_services::runs::delegation_for(
                    &cell.owner,
                    &request.caller,
                ),
            },
        },
    );
    Ok(Delegation {
        run_id,
        credential: bearer,
        audience: audience.clone(),
    })
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub async fn apply_machine_services_for_test(orch: &Orchestrator, reason: &str) {
        machine::apply_machine_services(orch, reason).await;
    }

    use cairn_fleet::project_services::declaration::{package_from_files, ServiceListing};

    use std::sync::atomic::AtomicU64;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub enum Boot {
        Ready,
        Exit,
        Hang,
    }

    #[derive(Default)]
    pub struct FakeHost {
        pub launches: AtomicU64,
        pub recovering_generation: AtomicU64,
        pub envs: StdMutex<Vec<Vec<(String, String)>>>,
        pub next_boot: StdMutex<Option<Boot>>,
        pub held_launch: StdMutex<Option<Arc<tokio::sync::Semaphore>>>,
        pub frames: StdMutex<Vec<Value>>,
        // WHY: a watch rather than a `Notify`: each host loop keeps its own last-seen version, so
        // a release sent while the loop handles a frame, or in the same poll as one, is still seen
        // on its next turn instead of being dropped with an unpolled `notified()`.
        pub releases: watch::Sender<u64>,
        pub refuse: StdMutex<VecDeque<LaunchError>>,
        pub refuse_placement: StdMutex<VecDeque<LaunchError>>,
        pub native_launches: StdMutex<Vec<NativeLaunchRecord>>,
        pub native_exits: StdMutex<HashMap<String, NativeExit>>,
        pub native_ended: StdMutex<Vec<String>>,
        pub probe_answer: StdMutex<Option<Result<String, String>>>,
        pub probes: AtomicU64,
        pub machines: StdMutex<Option<Vec<MachineView>>>,
        pub scripted: StdMutex<VecDeque<Option<&'static str>>>,
    }

    pub type NativeExit = mpsc::UnboundedSender<(Option<i32>, bool)>;

    #[derive(Debug, Clone)]
    pub struct NativeLaunchRecord {
        pub machine: String,
        pub program: String,
        pub args: Vec<String>,
        pub env: Vec<(String, String)>,
    }

    impl FakeHost {
        pub fn launch_native(
            self: &Arc<Self>,
            spec: &LaunchSpec,
        ) -> Result<HostProcess, LaunchError> {
            let ServiceOwner::Pack { machine, .. } = &spec.owner else {
                panic!("a native launch is a machine service's");
            };
            let native = spec
                .native
                .clone()
                .expect("a native launch names its program");
            self.native_launches
                .lock()
                .unwrap()
                .push(NativeLaunchRecord {
                    machine: machine.clone(),
                    program: native.program,
                    args: native.args,
                    env: spec.env.clone(),
                });
            let (lines, mut input) = mpsc::unbounded_channel::<Option<Vec<u8>>>();
            let (exit, mut exits) = mpsc::unbounded_channel::<(Option<i32>, bool)>();
            self.native_exits
                .lock()
                .unwrap()
                .insert(machine.clone(), exit);
            let (events, receiver) = mpsc::unbounded_channel();
            let (host, ended) = (self.clone(), machine.clone());
            cairn_common::task::spawn(async move {
                let (code, detail, executor_lost) = loop {
                    tokio::select! {
                        line = input.recv() => match line {
                            Some(Some(bytes)) => { let _ = events.send(HostEvent::Stdout(bytes)); }
                            _ => break (None, "killed".to_string(), false),
                        },
                        exit = exits.recv() => {
                            let (code, lost) = exit.unwrap_or((None, false));
                            break (code, "the process exited".to_string(), lost);
                        }
                    }
                };
                host.native_ended.lock().unwrap().push(ended);
                let _ = events.send(HostEvent::Exited {
                    code,
                    detail,
                    executor_lost,
                });
            });
            Ok(HostProcess {
                input: Arc::new(FakeInput { lines }),
                events: receiver,
                executor: machine.clone(),
            })
        }
    }

    impl FakeHost {
        pub fn release_slow(&self) {
            self.releases.send_modify(|release| *release += 1);
        }

        pub fn frames_of(&self, kind: &str) -> Vec<Value> {
            self.frames
                .lock()
                .unwrap()
                .iter()
                .filter(|frame| frame["type"] == kind)
                .cloned()
                .collect()
        }
    }

    pub struct FakeInput {
        pub lines: mpsc::UnboundedSender<Option<Vec<u8>>>,
    }

    #[async_trait]
    impl HostInput for FakeInput {
        async fn write(&self, bytes: &[u8]) -> Result<(), String> {
            self.lines
                .send(Some(bytes.to_vec()))
                .map_err(|_| "the fake process is gone".to_string())
        }

        async fn kill(&self) {
            let _ = self.lines.send(None);
        }
    }

    pub fn out(events: &mpsc::UnboundedSender<HostEvent>, frame: Value) {
        let mut line = serde_json::to_vec(&frame).unwrap();
        line.push(b'\n');
        let _ = events.send(HostEvent::Stdout(line));
    }

    struct FakeServiceHost(Arc<FakeHost>);

    #[async_trait]
    impl ServiceHost for FakeServiceHost {
        async fn recover_cold_resident(
            &self,
            _host: &dyn LeaseLaunchHost,
            _spec: &LaunchSpec,
            expected: Option<u64>,
        ) -> Result<Option<(u64, String)>, LaunchError> {
            let generation = self.0.recovering_generation.load(Ordering::Acquire);
            if generation == 0 {
                return Ok(None);
            }
            assert!(expected.is_none_or(|old| old == generation));
            Ok(Some((
                generation,
                "old service calls remain active after the drain deadline".into(),
            )))
        }

        async fn callback(
            &self,
            host: &dyn LeaseLaunchHost,
            _spec: &LaunchSpec,
        ) -> Result<cairn_fleet::project_services::types::ResidentCallback, LaunchError> {
            if let Some(refusal) = self.0.refuse_placement.lock().unwrap().pop_front() {
                return Err(refusal);
            }
            Ok(
                cairn_fleet::project_services::types::ResidentCallback::Direct {
                    url: host.runner_callback_url(),
                },
            )
        }

        async fn launch(
            &self,
            _host: &dyn LeaseLaunchHost,
            spec: &LaunchSpec,
        ) -> Result<HostProcess, LaunchError> {
            if let Some(refusal) = self.0.refuse.lock().unwrap().pop_front() {
                return Err(refusal);
            }
            if spec.native.is_some() {
                return self.0.launch_native(spec);
            }
            self.0.launches.fetch_add(1, Ordering::AcqRel);
            self.0.envs.lock().unwrap().push(spec.env.clone());
            let held = self.0.held_launch.lock().unwrap().take();
            if let Some(held) = held {
                held.acquire().await.unwrap().forget();
            }
            let boot = self
                .0
                .next_boot
                .lock()
                .unwrap()
                .take()
                .unwrap_or(Boot::Ready);
            let generation = spec.generation;
            let (lines, mut input) = mpsc::unbounded_channel::<Option<Vec<u8>>>();
            let (events, receiver) = mpsc::unbounded_channel();
            let host = self.0.clone();
            let mut releases = self.0.releases.subscribe();
            cairn_common::task::spawn(async move {
                let mut slow: Vec<String> = Vec::new();
                let mut lingering: Vec<Value> = Vec::new();
                let mut draining = false;
                let finish = |events: &mpsc::UnboundedSender<HostEvent>, code| {
                    let _ = events.send(HostEvent::Exited {
                        code,
                        detail: "the process exited".into(),
                        executor_lost: false,
                    });
                };
                loop {
                    tokio::select! {
                        line = input.recv() => {
                            let Some(Some(bytes)) = line else {
                                finish(&events, None);
                                return;
                            };
                            let frame: Value = serde_json::from_slice(&bytes).unwrap();
                            host.frames.lock().unwrap().push(frame.clone());
                            let id = frame["id"].clone();
                            match frame["type"].as_str().unwrap() {
                                "hello" if boot == Boot::Hang => {}
                                "hello" if boot == Boot::Exit => {
                                    let _ = events.send(HostEvent::Stderr(b"boot failed: syntax error\n".to_vec()));
                                    finish(&events, Some(1));
                                    return;
                                }
                                "hello" => out(&events, json!({"type": "ready", "methods": ["echo", "slow", "crash", "hang"]})),
                                "call" if draining => out(&events, json!({"type": "result", "id": id, "ok": false, "error": {"message": "the service is draining", "code": "draining"}})),
                                "call" => match frame["method"].as_str().unwrap() {
                                    "echo" => out(&events, json!({"type": "result", "id": id, "ok": true, "value": {"params": frame["params"], "generation": generation}})),
                                    "slow" => slow.push(id.as_str().unwrap().to_string()),
                                    "crash" => {
                                        let _ = events.send(HostEvent::Stderr(b"panic: on purpose\n".to_vec()));
                                        finish(&events, Some(3));
                                        return;
                                    }
                                    "hang" => {}
                                    "scripted" => match host.scripted.lock().unwrap().pop_front().flatten() {
                                        None => out(&events, json!({"type": "result", "id": id, "ok": true, "value": {}})),
                                        Some(code) => out(&events, json!({"type": "result", "id": id, "ok": false, "error": {"message": format!("scripted {code}"), "code": code}})),
                                    },
                                    "linger" => lingering.push(id),
                                    "lose" => {
                                        let _ = events.send(HostEvent::MachineLost {
                                            executor_id: "pi1".into(),
                                        });
                                        let _ = events.send(HostEvent::Exited {
                                            code: None,
                                            detail: "its event stream closed".into(),
                                            executor_lost: false,
                                        });
                                        return;
                                    }
                                    other => out(&events, json!({"type": "result", "id": id, "ok": false, "error": {"message": format!("no {other}"), "code": "unknown_method"}})),
                                },
                                "drain" => {
                                    draining = true;
                                    if slow.is_empty() {
                                        out(&events, json!({"type": "drained"}));
                                        finish(&events, Some(0));
                                        return;
                                    }
                                }
                                "cancel" => {
                                    if let Some(at) = lingering.iter().position(|call| frame["id"] == *call) {
                                        lingering.remove(at);
                                        out(&events, json!({"type": "result", "id": id, "ok": true, "value": {"late": true}}));
                                    }
                                }
                                _ => {}
                            }
                        }
                        Ok(()) = releases.changed() => {
                            for id in slow.drain(..) {
                                out(&events, json!({"type": "result", "id": id, "ok": true, "value": {"slow": true, "generation": generation}}));
                            }
                            if draining {
                                out(&events, json!({"type": "drained"}));
                                finish(&events, Some(0));
                                return;
                            }
                        }
                    }
                }
            });
            Ok(HostProcess {
                input: Arc::new(FakeInput { lines }),
                events: receiver,
                executor: "fake".into(),
            })
        }

        async fn probe(
            &self,
            _host: &dyn LeaseLaunchHost,
            _spec: &LaunchSpec,
            _program: &str,
            _args: Vec<String>,
            _timeout: Duration,
        ) -> Result<ProbeOutput, String> {
            self.0.probes.fetch_add(1, Ordering::AcqRel);
            match self.0.probe_answer.lock().unwrap().clone() {
                None => Ok(ProbeOutput {
                    stdout: br#"{"ready": true}"#.to_vec(),
                    stderr: Vec::new(),
                    exit_code: Some(0),
                }),
                Some(Ok(json)) => Ok(ProbeOutput {
                    stdout: json.into_bytes(),
                    stderr: Vec::new(),
                    exit_code: Some(0),
                }),
                Some(Err(error)) => Err(error),
            }
        }

        fn machines(&self, host: &dyn LeaseLaunchHost) -> Vec<MachineView> {
            self.0
                .machines
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| host.machines())
        }

        async fn release(&self, _project_id: &str, _owner: &ServiceOwner, _service: &str) {}
    }

    pub type PackageFiles = Vec<(String, Vec<u8>)>;

    #[derive(Default)]
    pub struct FakeSource {
        pub packages: RwLock<HashMap<String, PackageFiles>>,
        pub idle: StdMutex<Option<Duration>>,
        pub held: StdMutex<Option<(String, Arc<tokio::sync::Semaphore>)>>,
        pub packs: StdMutex<Vec<(String, Arc<dyn ServiceSource>)>>,
    }

    impl FakeSource {
        pub fn build(&self, id: &str, files: PackageFiles) -> Result<ServicePackage, String> {
            let mut package = package_from_files(id, files)?;
            if let Some(idle) = *self.idle.lock().unwrap() {
                if package.declaration.idle_stop_after.is_some() {
                    package.declaration.idle_stop_after = Some(idle);
                }
            }
            Ok(package)
        }
    }

    impl FakeSource {
        pub fn put(&self, id: &str, manifest: &str, main: &str) {
            self.packages.write().unwrap().insert(
                id.into(),
                vec![
                    ("service.yaml".into(), manifest.as_bytes().to_vec()),
                    ("main.ts".into(), main.as_bytes().to_vec()),
                ],
            );
        }
    }

    impl ServiceSource for FakeSource {
        fn revision(&self) -> &str {
            "fake"
        }

        fn list(&self) -> Result<Vec<ServiceListing>, String> {
            let packages = self.packages.read().unwrap();
            let mut ids: Vec<&String> = packages.keys().collect();
            ids.sort();
            Ok(ids
                .into_iter()
                .map(|id| ServiceListing {
                    id: id.clone(),
                    declaration: self.build(id, packages[id].clone()).map(|p| p.declaration),
                })
                .collect())
        }

        fn package(&self, id: &str) -> Result<Option<ServicePackage>, String> {
            self.packages
                .read()
                .unwrap()
                .get(id)
                .map(|files| self.build(id, files.clone()))
                .transpose()
        }
    }

    pub struct FakeProvider(pub Arc<FakeSource>);

    #[async_trait]
    impl SourceProvider for FakeProvider {
        async fn open(
            &self,
            host: &dyn ServiceSourceHost,
            project_id: &str,
            owner: &ServiceOwner,
        ) -> Result<Arc<dyn ServiceSource>, String> {
            let held = self
                .0
                .held
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(thread, _)| owner.thread_id() == Some(thread.as_str()))
                .map(|(_, gate)| gate.clone());
            if let Some(gate) = held {
                let _ = gate.acquire().await;
            }
            match owner {
                ServiceOwner::Project => Ok(self.0.clone()),
                ServiceOwner::Thread { .. } => OwnerSources.open(host, project_id, owner).await,
                ServiceOwner::Pack { pack, machine, .. } => {
                    host.open_pack_source(self.packs(host), pack, machine)
                }
            }
        }

        fn packs(&self, _host: &dyn ServiceSourceHost) -> Vec<(String, Arc<dyn ServiceSource>)> {
            self.0.packs.lock().unwrap().clone()
        }
    }

    pub const ECHO: &str = "name: Echo\nlimits:\n  callTimeoutSeconds: 5\n";

    pub fn install_fakes(orch: &Orchestrator) -> (Arc<FakeHost>, Arc<FakeSource>) {
        let agents = orch.config_dir.join("agents");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(
            agents.join("thread.md"),
            "---\nname: Thread\ndescription: Holds a topic\nmodels: [lg]\n---\nHold the topic.\n",
        )
        .unwrap();
        let host = Arc::new(FakeHost::default());
        let source = Arc::new(FakeSource::default());
        source.put("echo", ECHO, "serve({})");
        orch.project_services.supervisor.install_for_test(
            Arc::new(FakeServiceHost(host.clone())),
            Arc::new(FakeProvider(source.clone())),
        );
        (host, source)
    }

    pub struct Harness {
        pub orch: Orchestrator,
        pub host: Arc<FakeHost>,
        pub source: Arc<FakeSource>,
        pub _config: tempfile::TempDir,
    }

    pub fn probe_key() -> cairn_config::fleet::MachineServiceKey {
        "kit/probe".parse().unwrap()
    }

    pub fn select(h: &Harness, machine: &str) {
        crate::config::settings::mutate_fleet(
            &h.orch.config_dir,
            |config| {
                config.machine_services.select(
                    probe_key(),
                    machine,
                    cairn_config::fleet::MachineSelection::overriding("/opt/probe/bin/probe"),
                )
            },
            |_| {},
        )
        .unwrap();
    }

    pub async fn harness_on(orch: Orchestrator, config: tempfile::TempDir) -> Harness {
        cairn_fleet::project_services::testing::seed_project(&orch.db.local).await;
        let (host, source) = install_fakes(&orch);
        Harness {
            orch,
            host,
            source,
            _config: config,
        }
    }

    pub fn status(h: &Harness, service: &str) -> ServiceStatus {
        h.orch
            .project_services
            .supervisor
            .status("p", &ServiceOwner::Project, service)
            .expect("the service has a cell")
    }

    pub fn local() -> cairn_common::security::LeaseAudience {
        crate::callback::run_bearer::audience_for_host("127.0.0.1")
    }

    pub const PROBE_SHA: &str = "eb5765e715747caccda94ba30266d6d8616861bc9893ca152700546db938df54";

    pub fn native_manifest(transport: &str) -> String {
        format!(
            "name: Probe\nruntime: native\nplacement: per-machine\ntransport: {transport}\nargs: [serve]\nartifacts:\n  version: 1.0.0\n  prove: [--version]\n  targets:\n    x86_64-unknown-linux-gnu:\n      url: https://example.invalid/probe\n      sha256: {PROBE_SHA}\n      size: 10\n      executable: probe\nprobe:\n  args: [status]\n  every: 5m\n  ready: /ready\n  reason: [/reason]\n  waitingForOperator: [permission-denied]\n"
        )
    }

    pub struct MachineHarness {
        pub h: Harness,
        pub _pack: tempfile::TempDir,
    }

    pub fn view(name: &str) -> MachineView {
        MachineView {
            floors_service_residents: true,
            name: name.to_string(),
            target: Some("x86_64-unknown-linux-gnu".to_string()),
            installed: Vec::new(),
        }
    }

    pub fn machine_harness_on(h: Harness, transport: &str, machines: &[&str]) -> MachineHarness {
        let pack = tempfile::tempdir().unwrap();
        let dir = pack.path().join("services/probe");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("service.yaml"), native_manifest(transport)).unwrap();
        h.source.packs.lock().unwrap().push((
            "kit".to_string(),
            Arc::new(
                cairn_fleet::project_services::pack_source::PackServiceSource::at_root(
                    "kit",
                    pack.path().to_path_buf(),
                ),
            ),
        ));
        *h.host.machines.lock().unwrap() = Some(machines.iter().map(|name| view(name)).collect());
        MachineHarness { h, _pack: pack }
    }

    pub fn instance_state(
        h: &Harness,
        machine: &str,
    ) -> cairn_fleet::project_services::machine::InstanceState {
        cairn_fleet::project_services::machine::instances(&h.orch, &probe_key())
            .into_iter()
            .find(|instance| instance.machine == machine)
            .expect("the machine is selected")
            .state
    }
}

pub mod machine;
