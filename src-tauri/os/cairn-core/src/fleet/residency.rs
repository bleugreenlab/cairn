use crate::fleet::*;
use std::path::Path;

use cairn_common::executor_protocol::{
    CellOutcome, CellOwnerRef, ExecutorSelector, OwnerDeathPolicy, PeerFeature, RepositoryLocator,
    ResidencyAcquireRequest, ResidencyFailureKind, ResidencyFence, ResidencyFootprint,
    ResidencyHolder, ResidencyOperation, ResidencyResult, ScratchSyncEstimate,
};
use cairn_common::wire_vocabulary::CellPriority;

use crate::orchestrator::{Orchestrator, ResidencyPorts};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::candidate::HostedWork;
use cairn_fleet::placement::{classify_residency_failure, PlacementRefusal};
use cairn_fleet::residency_store::HomePrices;

const JOB_EXECUTION_HEARTBEAT_TIMEOUT_MS: u64 = 30 * 60 * 1000;
const JOB_EXECUTION_RECLAIM_GRACE_MS: u64 = 5 * 60 * 1000;

pub const TERMINAL_HEARTBEAT_TIMEOUT_MS: u64 = 5 * 60 * 1000;
pub const TERMINAL_RECLAIM_GRACE_MS: u64 = 5 * 60 * 1000;

pub async fn job_residency_request(
    db: &LocalDb,
    job_id: &str,
    base_commit: &str,
    wait_horizon_unix_ms: u64,
    waiting_since_unix_ms: u64,
) -> Result<ResidencyAcquireRequest, String> {
    let JobResidence {
        owner_ref,
        repo_path,
    } = job_residence(db, job_id).await?;
    let project_id = owner_ref.project_id.clone();
    Ok(ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder: ResidencyHolder::Job {
            job_id: job_id.to_string(),
        },
        owner_ref: Some(owner_ref),
        selector: None,
        executor: None,
        repository: RepositoryLocator::ColocatedPath {
            project_id: project_id.clone(),
            repository_id: project_id,
            absolute_path: repo_path,
        },
        initial_base_commit: base_commit.to_string(),
        footprint: ResidencyFootprint {
            memory_bytes: 64 * 1024 * 1024,
            disk_growth_bytes: 1024 * 1024 * 1024,
        },
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: JOB_EXECUTION_HEARTBEAT_TIMEOUT_MS,
            reclaim_grace_ms: JOB_EXECUTION_RECLAIM_GRACE_MS,
        },
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms,
        waiting_since_unix_ms: waiting_since_unix_ms.min(cairn_fleet::unix_time_ms()),
    })
}

pub struct JobResidence {
    pub owner_ref: CellOwnerRef,
    pub repo_path: String,
}

pub async fn job_residence(db: &LocalDb, job_id: &str) -> Result<JobResidence, String> {
    let owned_job_id = job_id.to_string();
    let (project_id, project_key, repo_path, node_name, issue_number, exec_seq) = db
        .read(move |conn| {
            let job_id = owned_job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT j.project_id, p.key, p.repo_path, j.node_name, i.number, e.seq
                        FROM jobs j
                        JOIN projects p ON j.project_id = p.id
                        LEFT JOIN executions e ON j.execution_id = e.id
                        LEFT JOIN runs r ON r.job_id = j.id
                        LEFT JOIN issues i ON r.issue_id = i.id
                        WHERE j.id = ?1
                        ORDER BY r.created_at DESC
                        LIMIT 1
                        ",
                        (job_id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row(format!("No job found for id {job_id}"))
                })?;
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                    row.opt_i64(4)?.map(|value| value as i32),
                    row.opt_i64(5)?.map(|value| value as i32),
                ))
            })
        })
        .await
        .map_err(|error| format!("resolve job execution environment: {error}"))?;
    Ok(JobResidence {
        owner_ref: CellOwnerRef {
            project_id,
            project_key: Some(project_key),
            issue_number,
            job_id: Some(job_id.to_string()),
            execution_seq: exec_seq,
            node_kind: node_name,
        },
        repo_path,
    })
}

// WHY: the live checkout is externally owned and Cairn never moves it, so the head is resolved
// with plain `git` and a caller must not follow this acquisition with a checkout refresh.
pub async fn live_checkout_residency_request(
    owner_id: &str,
    project_id: &str,
    repo_path: &str,
    owner_ref: Option<CellOwnerRef>,
    wait_horizon_unix_ms: u64,
) -> Result<ResidencyAcquireRequest, String> {
    let checkout = repo_path.to_string();
    let base_commit = tokio::task::spawn_blocking(move || {
        let output = cairn_common::spawn::command("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(&checkout)
            .output()
            .map_err(|error| format!("resolve project checkout head: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "resolve project checkout head: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    })
    .await
    .map_err(|error| format!("live checkout head resolution task failed: {error}"))??;

    Ok(ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder: ResidencyHolder::ProjectTerminals {
            project_id: owner_id.to_string(),
        },
        owner_ref,
        selector: None,
        executor: None,
        repository: RepositoryLocator::ExistingCheckout {
            project_id: project_id.to_string(),
            repository_id: project_id.to_string(),
            absolute_path: repo_path.to_string(),
        },
        initial_base_commit: base_commit,
        footprint: ResidencyFootprint {
            memory_bytes: 64 * 1024 * 1024,
            disk_growth_bytes: 0,
        },
        // WHY: terminal recovery is sized from these exact constants, and a thread's REPL
        // shares its terminals' holder, so one owner has one death policy.
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: TERMINAL_HEARTBEAT_TIMEOUT_MS,
            reclaim_grace_ms: TERMINAL_RECLAIM_GRACE_MS,
        },
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms,
        waiting_since_unix_ms: cairn_fleet::unix_time_ms(),
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn acquire_job_residency(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    base_commit: &str,
    wait_horizon_unix_ms: u64,
    waiting_since_unix_ms: u64,
    selector: Option<&ExecutorSelector>,
    explicit_executor_name: Option<&str>,
    scratch_sync: Option<ScratchSyncEstimate>,
    required_peer_features: &[PeerFeature],
    fenced_spawn: bool,
    hosted_work: HostedWork,
) -> Result<ResidencyFence, PlacementRefusal> {
    let mut request = job_residency_request(
        db,
        job_id,
        base_commit,
        wait_horizon_unix_ms,
        waiting_since_unix_ms,
    )
    .await
    .map_err(PlacementRefusal::structural)?;
    request.executor = selector.cloned();
    request.explicit_executor_name = explicit_executor_name.map(str::to_string);
    let mut prices = job_home_prices(orch, db, &request.holder, job_id, scratch_sync).await;
    prices.required_peer_features = required_peer_features.to_vec();
    prices.fenced_spawn = fenced_spawn;
    prices.hosted_work = Some(hosted_work);
    let fence =
        acquire_with_logging(orch.residency_ports().as_ref(), request, true, prices).await?;
    let _ = renew(orch, &fence).await;
    Ok(fence)
}

async fn job_home_prices(
    orch: &Orchestrator,
    db: &LocalDb,
    holder: &ResidencyHolder,
    job_id: &str,
    scratch_sync: Option<ScratchSyncEstimate>,
) -> HomePrices {
    let home_affinity = (crate::threads::job_owner(db, job_id).await
        == crate::threads::JobOwner::Thread)
        .then(|| orch.fleet.thread_home_affinity(holder));
    HomePrices {
        home_affinity,
        scratch_sync,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
        hosted_work: None,
    }
}

pub async fn job_residency_acquisition(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    wait_horizon_unix_ms: u64,
) -> Result<ResidencyAcquireRequest, String> {
    let residence = job_residence(db, job_id).await?;
    let owned_job_id = job_id.to_string();
    let branch = db
        .query_opt_text("SELECT branch FROM jobs WHERE id = ?1", (owned_job_id,))
        .await
        .map_err(|error| format!("resolve job branch: {error}"))?
        .filter(|branch| !branch.is_empty());
    match branch {
        Some(branch) => {
            let base_commit =
                resolve_logical_commit(orch, std::path::Path::new(&residence.repo_path), &branch)
                    .await?;
            job_residency_request(
                db,
                job_id,
                &base_commit,
                wait_horizon_unix_ms,
                cairn_fleet::unix_time_ms(),
            )
            .await
        }
        None => {
            live_checkout_residency_request(
                job_id,
                &residence.owner_ref.project_id.clone(),
                &residence.repo_path,
                Some(residence.owner_ref),
                wait_horizon_unix_ms,
            )
            .await
        }
    }
}

pub async fn resolve_logical_commit(
    orch: &Orchestrator,
    repository_path: &Path,
    branch: &str,
) -> Result<String, String> {
    let jj_binary_path = orch.jj_binary_path.clone();
    let config_dir = orch.config_dir.clone();
    let repository_path = repository_path.to_path_buf();
    let branch = branch.to_string();
    tokio::task::spawn_blocking(move || {
        let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
        let store = cairn_core_base::jj::project_store_dir(&config_dir, &repository_path);
        cairn_core_base::jj::bookmark_commit(&jj, &store, &branch).ok_or_else(|| {
            format!("logical branch `{branch}` does not resolve to a committed head")
        })
    })
    .await
    .map_err(|error| format!("logical branch resolution task failed: {error}"))?
}

pub async fn acquire(
    orch: &Orchestrator,
    request: ResidencyAcquireRequest,
) -> Result<ResidencyFence, PlacementRefusal> {
    acquire_with_logging(orch.residency_ports(), request, true, HomePrices::default()).await
}

pub(crate) async fn acquire_service_residency(
    ports: &ResidencyPorts,
    request: ResidencyAcquireRequest,
    fenced_spawn: bool,
    log_failure: bool,
) -> Result<ResidencyFence, PlacementRefusal> {
    let prices = HomePrices {
        fenced_spawn,
        ..HomePrices::default()
    };
    acquire_with_logging(ports, request, log_failure, prices).await
}

async fn acquire_with_logging(
    ports: &ResidencyPorts,
    request: ResidencyAcquireRequest,
    log_failure: bool,
    prices: HomePrices,
) -> Result<ResidencyFence, PlacementRefusal> {
    let holder = request.holder.clone();
    let result = ports
        .fleet
        .acquire_priced_home(ports, request, prices)
        .await;
    let cell = match result {
        ResidencyResult::State { cell } => cell,
        ResidencyResult::ConflictMaterialized { cell, .. } => cell,
        ResidencyResult::ServiceRecovering { .. } | ResidencyResult::CheckoutHeld { .. } => {
            return Err(PlacementRefusal::structural(
                "acquisition returned a held checkout refresh",
            ));
        }
        ResidencyResult::Failed {
            kind,
            diagnostic,
            cell_outcome,
            ..
        } => {
            let verdict = classify_residency_failure(
                &kind,
                cell_outcome.as_deref(),
                ports.fleet.residency_link_restoration(&holder),
            );
            let diagnostic = match cell_outcome.as_deref() {
                Some(CellOutcome::Unavailable {
                    diagnostic: placement,
                    ..
                }) if !placement.is_empty() => format!("{diagnostic}: {placement}"),
                _ => diagnostic,
            };
            if log_failure {
                tracing::warn!(%holder, ?kind, ?verdict, %diagnostic, "residency acquisition failed");
            }
            return Err(PlacementRefusal {
                verdict,
                kind: Some(kind),
                diagnostic,
            });
        }
        ResidencyResult::Released { .. } => {
            return Err(PlacementRefusal::structural(
                "its execution environment was released while it was being acquired",
            ));
        }
    };
    let residency = cell.residency.as_ref().ok_or_else(|| {
        PlacementRefusal::structural("acquisition returned a cell with no residency")
    })?;
    Ok(ResidencyFence {
        holder,
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: cell.cell_epoch,
    })
}

async fn operation(
    ports: &ResidencyPorts,
    operation: ResidencyOperation,
    action: &str,
) -> Result<ResidencyResult, String> {
    let result = ports.fleet.operate_residency(ports, operation).await;
    match result {
        ResidencyResult::State { .. } | ResidencyResult::Released { .. } => Ok(result),
        other => Err(format!("execution environment {action} failed: {other:?}")),
    }
}

pub async fn refresh(
    orch: &Orchestrator,
    fence: &ResidencyFence,
    commit: &str,
) -> Result<(), String> {
    refreshed_cell(orch, fence, commit).await.map(|_| ())
}

pub(crate) async fn refreshed_cell(
    orch: &Orchestrator,
    fence: &ResidencyFence,
    commit: &str,
) -> Result<cairn_common::executor_protocol::PersistentCellState, String> {
    match operation(
        orch.residency_ports(),
        ResidencyOperation::RefreshCheckout {
            fence: fence.clone(),
            base_commit: commit.to_string(),
            require_clean: false,
            hold_for_terminal_command: false,
        },
        "checkout refresh",
    )
    .await?
    {
        ResidencyResult::State { cell } => Ok(cell),
        other => Err(format!(
            "execution environment checkout refresh answered without its cell: {other:?}"
        )),
    }
}

pub async fn renew(orch: &Orchestrator, fence: &ResidencyFence) -> Result<(), String> {
    renew_with_ports(orch.residency_ports(), fence).await
}

pub(crate) async fn renew_with_ports(
    ports: &ResidencyPorts,
    fence: &ResidencyFence,
) -> Result<(), String> {
    operation(
        ports,
        ResidencyOperation::Renew {
            fence: fence.clone(),
        },
        "renewal",
    )
    .await?;
    Ok(())
}

async fn teardown(
    ports: &ResidencyPorts,
    operation: ResidencyOperation,
    action: &str,
) -> Result<(), String> {
    match ports.fleet.operate_residency(ports, operation).await {
        ResidencyResult::State { .. } | ResidencyResult::Released { .. } => Ok(()),
        ResidencyResult::Failed {
            kind: ResidencyFailureKind::NotFound,
            diagnostic,
            ..
        } => {
            tracing::debug!(%diagnostic, "execution environment {action} found nothing to undo");
            Ok(())
        }
        other => Err(format!("execution environment {action} failed: {other:?}")),
    }
}

pub async fn stop(
    orch: &Orchestrator,
    fence: &ResidencyFence,
    process_key: &str,
) -> Result<(), String> {
    stop_with_ports(orch.residency_ports(), fence, process_key).await
}

pub(crate) async fn stop_with_ports(
    ports: &ResidencyPorts,
    fence: &ResidencyFence,
    process_key: &str,
) -> Result<(), String> {
    teardown(
        ports,
        ResidencyOperation::StopProcess {
            fence: fence.clone(),
            process_key: process_key.to_string(),
        },
        "process stop",
    )
    .await
}

pub async fn release(orch: &Orchestrator, fence: &ResidencyFence) -> Result<(), String> {
    release_with_ports(orch.residency_ports(), fence).await
}

pub(crate) async fn release_with_ports(
    ports: &ResidencyPorts,
    fence: &ResidencyFence,
) -> Result<(), String> {
    teardown(
        ports,
        ResidencyOperation::Release {
            fence: fence.clone(),
        },
        "release",
    )
    .await
}

pub(crate) async fn rollback(orch: &Orchestrator, fence: &ResidencyFence, process_key: &str) {
    orch.fleet
        .resident_relays()
        .revoke_process(&fence.holder, process_key);
    let _ = stop(orch, fence, process_key).await;
    let _ = release(orch, fence).await;
}

pub fn acquisition_refusal_text(result: &ResidencyResult) -> Option<String> {
    let ResidencyResult::Failed {
        diagnostic,
        cell_outcome,
        ..
    } = result
    else {
        return None;
    };
    Some(match cell_outcome.as_deref() {
        Some(CellOutcome::Unavailable {
            diagnostic: placement,
            ..
        }) if !placement.is_empty() => format!("{diagnostic}: {placement}"),
        _ => diagnostic.clone(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResidentHome {
    pub executor_name: String,
    pub satisfies_selector: Option<bool>,
    pub live: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResidentPlacement {
    Acquire,
    Rehome { from: String },
    Refuse(String),
}

pub(crate) fn decide_resident_placement(
    surface: &str,
    selector: Option<&ExecutorSelector>,
    home: Option<&ResidentHome>,
) -> ResidentPlacement {
    let Some(selector) = selector.filter(|selector| !selector.is_empty()) else {
        return ResidentPlacement::Acquire;
    };
    let Some(home) = home.filter(|home| home.satisfies_selector == Some(false)) else {
        return ResidentPlacement::Acquire;
    };
    if home.live.is_empty() {
        return ResidentPlacement::Rehome {
            from: home.executor_name.clone(),
        };
    }
    let (holders, verb, pronoun) = match home.live.as_slice() {
        [only] => (only.clone(), "holds", "it"),
        many => (many.join(", "), "hold", "them"),
    };
    ResidentPlacement::Refuse(format!(
        "{surface} was not started: {holders} {verb} this job's environment on **{machine}**, which does not match {destination}. Stop {pronoun} first, or create {surface} without `executor` to join it on **{machine}**. Nothing was started.",
        machine = home.executor_name,
        destination = selector_destination(selector),
    ))
}

fn selector_destination(selector: &ExecutorSelector) -> String {
    match &selector.name {
        Some(name) => format!("**{name}**"),
        None => format!("an executor matching {}", selector.describe()),
    }
}

pub async fn place_for_resident_process(
    orch: &Orchestrator,
    db: &LocalDb,
    holder: &ResidencyHolder,
    job_id: Option<&str>,
    selector: Option<&ExecutorSelector>,
    surface: &str,
) -> Result<Option<String>, String> {
    let Some(selector) = selector.filter(|selector| !selector.is_empty()) else {
        return Ok(None);
    };
    let home = match orch.fleet.residency_route_executor(holder) {
        None => None,
        Some(executor_id) => {
            let satisfies_selector = orch
                .fleet
                .recorded_executor_satisfies_selector(&executor_id, selector);
            let live = match satisfies_selector {
                Some(false) => resident_occupants(orch, db, holder, job_id).await,
                _ => Vec::new(),
            };
            Some(ResidentHome {
                executor_name: orch.fleet.executor_name_for_text(&executor_id),
                satisfies_selector,
                live,
            })
        }
    };
    match decide_resident_placement(surface, Some(selector), home.as_ref()) {
        ResidentPlacement::Acquire => Ok(None),
        ResidentPlacement::Refuse(refusal) => Err(refusal),
        ResidentPlacement::Rehome { from } => {
            if let Some(fence) = orch.fleet.residency_fence(holder) {
                release(orch, &fence).await.map_err(|error| {
                    format!("{surface} was not started: this job's environment on **{from}** could not be released to move it ({error}). Nothing was started.")
                })?;
            }
            tracing::info!(
                %holder,
                from = %from,
                wanted = %selector.describe(),
                "{surface} named a machine its environment's host does not satisfy, and nothing live held the environment there, so it is re-homed"
            );
            Ok(Some(from))
        }
    }
}

pub fn verify_resident_landing(
    orch: &Orchestrator,
    holder: &ResidencyHolder,
    selector: Option<&ExecutorSelector>,
    surface: &str,
) -> Result<Option<String>, String> {
    let Some(executor_id) = orch.fleet.residency_route_executor(holder) else {
        return Ok(None);
    };
    let machine = orch.fleet.executor_name_for_text(&executor_id);
    if let Some(selector) = selector.filter(|selector| !selector.is_empty()) {
        if orch
            .fleet
            .recorded_executor_satisfies_selector(&executor_id, selector)
            == Some(false)
        {
            return Err(format!(
                "{surface} was not started: this job's environment is on **{machine}**, which does not match {}. Nothing was started.",
                selector_destination(selector)
            ));
        }
    }
    Ok(Some(machine))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResidentLanding {
    pub machine: Option<String>,
    pub rehomed_from: Option<String>,
}

impl ResidentLanding {
    pub fn describe(&self) -> String {
        let mut text = match &self.machine {
            Some(machine) => format!(" on **{machine}**"),
            None => String::new(),
        };
        if let Some(from) = &self.rehomed_from {
            text.push_str(&format!(
                ". This job's environment moved here from **{from}**, where nothing live held it; uncommitted files and installed packages there did not move"
            ));
        }
        text
    }
}

use cairn_fleet::project_services::types::ResidentCallback;

pub(crate) fn resident_callback_audience(
    callback: &ResidentCallback,
) -> Result<cairn_common::security::LeaseAudience, String> {
    match callback {
        ResidentCallback::Direct { url } => crate::callback::run_bearer::audience_for_url(url),
        ResidentCallback::Relayed { executor_id } => {
            Ok(crate::callback::run_bearer::relay_audience(executor_id))
        }
    }
}

pub(crate) fn runner_callback_url(orch: &Orchestrator) -> String {
    format!("http://127.0.0.1:{}/api/mcp", orch.mcp_callback_port)
}

const CALLBACK_URL_ENV: &str = "CAIRN_CALLBACK_URL";
const MCP_SECRET_ENV: &str = "CAIRN_MCP_SECRET";

pub fn route_resident_callbacks(
    orch: &Orchestrator,
    holder: &ResidencyHolder,
    process_key: &str,
    owner_job: Option<&str>,
    run_id: Option<&str>,
    env: Vec<(String, String)>,
) -> Result<RoutedResidentEnv, String> {
    let placed = orch.fleet.residency_route_executor(holder);
    route_resident_callbacks_on(
        orch,
        placed.as_deref(),
        holder,
        process_key,
        resident_authority(owner_job, run_id),
        env,
    )
}

pub fn resident_authority(
    owner_job: Option<&str>,
    run_id: Option<&str>,
) -> cairn_fleet::resident_relay::RegisteredAuthority {
    use cairn_fleet::resident_relay::RegisteredAuthority;
    match owner_job {
        Some(job_id) => RegisteredAuthority::Job {
            job_id: job_id.to_string(),
        },
        None => RegisteredAuthority::Run {
            run_id: run_id.map(str::to_string),
        },
    }
}

pub(crate) fn route_resident_callbacks_on(
    orch: &Orchestrator,
    placed: Option<&str>,
    holder: &ResidencyHolder,
    process_key: &str,
    authority: cairn_fleet::resident_relay::RegisteredAuthority,
    mut env: Vec<(String, String)>,
) -> Result<RoutedResidentEnv, String> {
    let executor_id = match placed {
        Some(executor_id) => executor_id.to_string(),
        None => orch.fleet.job_home_executor(holder).ok_or_else(|| {
            "no executor is connected to relay this process's callbacks to the runner".to_string()
        })?,
    };
    env.retain(|(name, _)| name != CALLBACK_URL_ENV && name != MCP_SECRET_ENV);
    let minted =
        orch.fleet
            .resident_relays()
            .register(&executor_id, holder, process_key, authority);
    if let Some(capability) = minted.capability {
        env.push((MCP_SECRET_ENV.to_string(), capability));
    }
    if let Err(refusal) = refuse_runner_credentials(orch, &env) {
        orch.fleet.resident_relays().revoke(&minted.grant.relay_id);
        return Err(refusal);
    }
    Ok(RoutedResidentEnv {
        env,
        relay: minted.grant,
    })
}

pub struct RoutedResidentEnv {
    pub env: Vec<(String, String)>,
    pub relay: cairn_common::executor_protocol::ResidentRelayGrant,
}

pub(crate) fn refuse_runner_credentials(
    orch: &Orchestrator,
    env: &[(String, String)],
) -> Result<(), String> {
    let secret = orch.mcp_auth.get_secret_for_mcp().ok();
    let runner_url = runner_callback_url(orch);
    for (name, value) in env {
        if secret.as_deref().is_some_and(|secret| secret == value) {
            return Err(format!(
                "refusing to start a process on another machine with this runner's MCP secret in `{name}`"
            ));
        }
        if name == CALLBACK_URL_ENV || *value == runner_url {
            return Err(format!(
                "refusing to start a process on another machine with a callback address in `{name}`; its executor provides one"
            ));
        }
    }
    Ok(())
}

pub(crate) fn refuse_runner_secret_in_start(
    process: &cairn_common::executor_protocol::ResidentProcessSpec,
    secret: Option<&str>,
) -> Result<(), String> {
    let Some(secret) = secret else {
        return Ok(());
    };
    match process.env.iter().find(|(_, value)| value == secret) {
        Some((name, _)) => Err(format!(
            "refusing to start a process with this runner's MCP secret in `{name}`: the machine credential speaks for no run, so a process is given a relay capability of its own"
        )),
        None => Ok(()),
    }
}

pub fn parse_resident_selector(value: &serde_json::Value) -> Result<ExecutorSelector, String> {
    let selector: ExecutorSelector = serde_json::from_value(value.clone()).map_err(|_| {
        "payload.executor takes `name` (one machine, as cairn://executors lists it) or `os` (any machine on that platform), optionally with `requiredToolchains`".to_string()
    })?;
    if selector.requires_macos_nested_sandbox_write || selector.containment.is_some() {
        return Err(
            "payload.executor takes `name`, `os`, and `requiredToolchains` only".to_string(),
        );
    }
    selector
        .validate()
        .map_err(|error| format!("payload.executor: {error}"))?;
    Ok(selector)
}

pub fn persisted_resident_selector(selector: Option<&ExecutorSelector>) -> Option<String> {
    selector
        .filter(|selector| !selector.is_empty())
        .and_then(|selector| serde_json::to_string(selector).ok())
}

pub fn resident_selector_from_row(
    column: Option<&str>,
) -> Result<Option<ExecutorSelector>, String> {
    match column {
        None => Ok(None),
        Some(json) => serde_json::from_str(json)
            .map(Some)
            .map_err(|error| format!("its recorded `executor` could not be read ({error})")),
    }
}

pub fn residency_machine_name(orch: &Orchestrator, holder: &ResidencyHolder) -> Option<String> {
    orch.fleet
        .residency_route_executor(holder)
        .map(|executor_id| orch.fleet.executor_name_for_text(&executor_id))
}

async fn resident_occupants(
    orch: &Orchestrator,
    db: &LocalDb,
    holder: &ResidencyHolder,
    job_id: Option<&str>,
) -> Vec<String> {
    let mut live = match job_id {
        Some(job_id) => job_live_processes(orch, db, job_id, false).await,
        None => Vec::new(),
    };
    if let Some(occupancy) = orch.fleet.residency_occupancy(holder) {
        if live.is_empty() {
            live.extend(
                occupancy
                    .live_processes()
                    .map(|(key, _)| format!("a live process (`{key}`)")),
            );
        }
        if occupancy.command.is_some() || occupancy.draining.is_some() {
            live.push("a run batch in flight".to_string());
        }
    }
    live
}

pub(crate) async fn job_live_processes(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    managed_branch_only: bool,
) -> Vec<String> {
    let owned_job_id = job_id.to_string();
    let terminals = db
        .read(move |conn| {
            let job_id = owned_job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT t.slug FROM job_terminals t
                         JOIN jobs j ON j.id = t.job_id
                         WHERE t.job_id = ?1
                           AND t.status = 'running'
                           AND (?2 = 0 OR COALESCE(j.branch, '') != '')
                         ORDER BY t.slug",
                        (job_id.as_str(), i64::from(managed_branch_only)),
                    )
                    .await?;
                let mut slugs = Vec::new();
                while let Some(row) = rows.next().await? {
                    slugs.push(row.text(0)?);
                }
                Ok(slugs)
            })
        })
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%job_id, %error, "could not list running terminals");
            Vec::new()
        });
    terminals
        .into_iter()
        .map(|slug| format!("terminal `{slug}`"))
        .chain(
            orch.repl_state
                .resident_slugs(job_id)
                .into_iter()
                .map(|slug| format!("REPL `{slug}`")),
        )
        .collect()
}

#[cfg(any(test, feature = "test-utils"))]
pub mod resident_callback_testing {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_common::executor_protocol::{
        ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity, ResidentProcessCwdRoot,
        ResidentProcessIoMode, ResidentProcessSpec,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    pub async fn orchestrator() -> Orchestrator {
        let db = cairn_core_base::storage::migrated_test_db("resident-callback.db").await;
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        OrchestratorBuilder::new(
            db_state,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    pub fn attach(orch: &Orchestrator, executor_id: &str, colocated: bool) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        std::mem::forget(receiver);
        orch.fleet
            .attach_advertised_executor(
                crate::fleet::ExecutorHello::current(ExecutorAdvertisement {
                    identity: ExecutorIdentity {
                        device_id: format!("{executor_id}-device"),
                        executor_id: executor_id.into(),
                        display_name: executor_id.into(),
                    },
                    capabilities: ExecutorCapabilities {
                        cross_linux_targets: Vec::new(),
                        os: std::env::consts::OS.into(),
                        arch: std::env::consts::ARCH.into(),
                        logical_cores: 8,
                        concurrency_capacity: None,
                        toolchains: Vec::new(),
                        projects_served: Vec::new(),
                        disk_budget_bytes: None,
                        memory_budget_bytes: None,
                        sandbox: None,
                        toolchain_detection: None,
                        build_prerequisites: None,
                        containment: None,
                        page_call_programs: None,
                        github_credential: None,
                        publish_isolation: None,
                        windows_isolation: None,
                        machine_services: Vec::new(),
                        credential_floor_service_residents: false,
                        resident_output_end: false,
                        terminal_command_hold: false,
                        service_recovery: false,
                        service_bounds: None,
                        fence_unavailable: None,
                    },
                    current_load: 0,
                    observed_at_unix_ms: chrono::Utc::now().timestamp_millis() as u64,
                    liveness_observed_at_unix_ms: None,
                    facts_stale_refresh_blocked: None,
                    last_refresh: None,
                    node_scratches: Vec::new(),
                }),
                sender,
                colocated,
            )
            .unwrap();
    }

    pub fn holder() -> ResidencyHolder {
        ResidencyHolder::Job {
            job_id: "job-1".into(),
        }
    }

    pub fn secret(orch: &Orchestrator) -> String {
        orch.mcp_auth.get_secret_for_mcp().unwrap()
    }

    pub fn runner_env(orch: &Orchestrator) -> Vec<(String, String)> {
        vec![
            ("CAIRN_RUN_ID".into(), "r-1".into()),
            (CALLBACK_URL_ENV.into(), runner_callback_url(orch)),
            (MCP_SECRET_ENV.into(), secret(orch)),
        ]
    }

    pub fn spec(env: Vec<(String, String)>) -> ResidentProcessSpec {
        ResidentProcessSpec {
            preview: None,
            stdout_framing: cairn_common::executor_protocol::ResidentStreamFraming::Bytes,
            runtime_packages: Vec::new(),
            program: "/bin/sh".into(),
            args: Vec::new(),
            launch_command: None,
            cwd: String::new(),
            cwd_root: ResidentProcessCwdRoot::Checkout,
            env,
            sandbox_mode: Default::default(),
            sandbox_policy: None,
            runtime_assets: Vec::new(),
            io: ResidentProcessIoMode::Pipe,
            node_scratch: None,
            relay: None,
        }
    }

    pub async fn seed_jobs(orch: &Orchestrator) {
        orch.db
            .local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at) VALUES('thread-job','p','idle','s',1,1);
                 INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at) VALUES('node-job','p','idle','s2',1,1);
                 INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at) VALUES('fresh-job','p','idle','s3',1,1);
                 INSERT INTO runs(id, project_id, job_id, status, started_at, created_at, updated_at) VALUES('r-1','p','thread-job','exited',4000000000,4000000000,4000000000);
                 INSERT INTO runs(id, project_id, job_id, status, started_at, created_at, updated_at) VALUES('r-2','p','node-job','exited',4000000000,4000000000,4000000000);",
            )
            .await
            .unwrap();
    }

    pub fn relayed_call(
        orch: &Orchestrator,
        holder: &ResidencyHolder,
        key: &str,
        authority: cairn_fleet::resident_relay::RegisteredAuthority,
        claimed_run: Option<&str>,
    ) -> Result<cairn_common::protocol::CallbackRequest, String> {
        let placed = orch.fleet.residency_route_executor(holder);
        let routed = route_resident_callbacks_on(
            orch,
            placed.as_deref(),
            holder,
            key,
            authority,
            runner_env(orch),
        )
        .unwrap();
        let capability = routed
            .env
            .iter()
            .find(|(name, _)| name == MCP_SECRET_ENV)
            .map(|(_, value)| value.clone())
            .unwrap();
        let relay_id = routed.relay.relay_id;
        orch.fleet
            .resident_relays()
            .bind(&relay_id, "local", 1)
            .unwrap();
        let mut payload = serde_json::json!({ "paths": ["cairn:~/todos"] });
        cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
        let mut request = cairn_common::protocol::CallbackRequest {
            cwd: "/tmp".into(),
            run_id: claimed_run.map(str::to_string),
            tool: "read_batch".into(),
            payload,
            ..Default::default()
        };
        let authorization =
            cairn_common::executor_protocol::RelayAuthorization(format!("Bearer {capability}"));
        cairn_fleet::resident_relay::authorize_resident_relay(
            &mut orch.fleet.resident_relays(),
            orch,
            "local",
            1,
            &cairn_fleet::resident_relay::ResidentRelayCall {
                relay_id: &relay_id,
                holder,
                process_key: key,
                process_generation: 1,
                authorization: &authorization,
            },
            &mut request,
        )
        .map(|()| request)
    }
}

#[cfg(test)]
mod resident_callback_tests {
    use super::resident_callback_testing::*;
    use super::*;
    use cairn_common::executor_protocol::ResidentProcessSpec;

    #[tokio::test]
    async fn an_unplaced_resident_with_no_executor_is_refused() {
        let orch = orchestrator().await;
        route_resident_callbacks_on(
            &orch,
            None,
            &holder(),
            "shell",
            cairn_fleet::resident_relay::RegisteredAuthority::Run {
                run_id: Some("r-1".into()),
            },
            runner_env(&orch),
        )
        .err()
        .expect("no relay, no start");
    }

    fn workflow_env(
        orch: &Orchestrator,
        placed: Option<&str>,
    ) -> Result<RoutedResidentEnv, String> {
        crate::backends::workflow::workflow_runtime_env(
            orch,
            &ResidencyHolder::Workflow {
                run_id: "wf-1".into(),
            },
            placed,
            "wf-1",
            "{}".into(),
            "return".into(),
        )
    }

    #[tokio::test]
    async fn a_workflow_is_relayed_without_the_runners_credentials_wherever_it_is_placed() {
        let orch = orchestrator().await;
        attach(&orch, "local", true);
        attach(&orch, "machine-b", false);
        for placed in [Some("machine-b"), None] {
            let routed = workflow_env(&orch, placed).unwrap();
            refuse_runner_credentials(&orch, &routed.env).unwrap();
            let process = ResidentProcessSpec {
                relay: Some(routed.relay.clone()),
                ..spec(routed.env.clone())
            };
            refuse_runner_secret_in_start(&process, Some(&secret(&orch))).unwrap();
            let names: Vec<&str> = routed.env.iter().map(|(name, _)| name.as_str()).collect();
            assert!(
                !names.contains(&CALLBACK_URL_ENV),
                "placed on {placed:?}: {names:?}"
            );
            assert!(
                !names.contains(&"CAIRN_HOME"),
                "placed on {placed:?}: {names:?}"
            );
            for kept in [
                ("CAIRN_RUN_ID", "wf-1"),
                ("CAIRN_WORKFLOW_ARGS", "{}"),
                ("CAIRN_WORKFLOW_OUTPUT", "return"),
            ] {
                assert!(
                    routed
                        .env
                        .contains(&(kept.0.to_string(), kept.1.to_string())),
                    "placed on {placed:?}: {names:?}"
                );
            }
            let capability = routed
                .env
                .iter()
                .find(|(name, _)| name == MCP_SECRET_ENV)
                .map(|(_, value)| value.clone())
                .expect("a capability of its own");
            assert_ne!(capability, secret(&orch));
        }
    }

    #[tokio::test]
    async fn rolling_back_a_relayed_start_revokes_its_relay() {
        let orch = orchestrator().await;
        let holder = ResidencyHolder::Workflow {
            run_id: "wf-1".into(),
        };
        workflow_env(&orch, Some("machine-away")).unwrap();
        assert_eq!(orch.fleet.resident_relays().len(), 1);
        let fence = ResidencyFence {
            holder,
            incarnation_id: "inc".into(),
            cell_epoch: 1,
        };
        rollback(&orch, &fence, "wf-1").await;
        assert_eq!(orch.fleet.resident_relays().len(), 0);
    }

    #[tokio::test]
    async fn an_environment_for_another_machine_is_refused_with_the_runners_credentials() {
        let orch = orchestrator().await;
        let with_secret = vec![("SOMETHING_ELSE".to_string(), secret(&orch))];
        assert!(refuse_runner_credentials(&orch, &with_secret)
            .unwrap_err()
            .contains("`SOMETHING_ELSE`"));
        let with_url = vec![("OTHER_URL".to_string(), runner_callback_url(&orch))];
        assert!(refuse_runner_credentials(&orch, &with_url).is_err());
        let clean = vec![("CAIRN_RUN_ID".to_string(), "r-1".to_string())];
        assert!(refuse_runner_credentials(&orch, &clean).is_ok());
    }

    #[tokio::test]
    async fn only_a_thread_owned_jobs_home_is_priced_toward_its_natural_machines() {
        let orch = orchestrator().await;
        let db = cairn_core_base::storage::migrated_test_db("home-prices-by-owner.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-issue','p',1,'An ordinary issue','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-thread','p','topic','active','none',1,1);
             INSERT INTO executions(id, issue_id, project_id, recipe_id, status, started_at, seq)
               VALUES ('e-issue','i-issue','p','build','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-issue','e-issue','i-issue','p','running','builder','builder',1,1);
             INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-thread','t-thread','p','running','thread','thread',1,1);",
        )
        .await
        .unwrap();
        let job = |job_id: &str| ResidencyHolder::Job {
            job_id: job_id.into(),
        };
        let warmth = ScratchSyncEstimate {
            holder_executor_id: None,
            per_executor_ms: Default::default(),
            uncovered_ms: 5,
        };

        let thread = job_home_prices(
            &orch,
            &db,
            &job("j-thread"),
            "j-thread",
            Some(warmth.clone()),
        )
        .await;
        assert_eq!(
            thread.home_affinity.map(|affinity| affinity.runner_os),
            Some(std::env::consts::OS.to_string())
        );
        assert_eq!(thread.scratch_sync.as_ref(), Some(&warmth));

        let issue =
            job_home_prices(&orch, &db, &job("j-issue"), "j-issue", Some(warmth.clone())).await;
        assert_eq!(
            issue.home_affinity, None,
            "branch work keeps spreading (tenet 1257)"
        );
        assert_eq!(
            issue.scratch_sync.as_ref(),
            Some(&warmth),
            "warmth is priced for every job's fresh home"
        );
    }

    #[test]
    fn a_start_carrying_the_secret_is_refused_where_it_leaves() {
        let carrying = spec(vec![(MCP_SECRET_ENV.into(), "machine-secret".into())]);
        assert!(
            refuse_runner_secret_in_start(&carrying, Some("machine-secret"))
                .unwrap_err()
                .contains("`CAIRN_MCP_SECRET`")
        );
        assert!(refuse_runner_secret_in_start(&carrying, None).is_ok());
    }
}

#[cfg(test)]
mod resident_placement_tests {
    use super::*;

    fn named(name: &str) -> ExecutorSelector {
        ExecutorSelector {
            name: Some(name.to_string()),
            ..ExecutorSelector::default()
        }
    }

    fn home(satisfies: Option<bool>, live: &[&str]) -> ResidentHome {
        ResidentHome {
            executor_name: "bginf-halo".to_string(),
            satisfies_selector: satisfies,
            live: live.iter().map(ToString::to_string).collect(),
        }
    }

    #[test]
    fn no_selector_joins_the_environment() {
        assert_eq!(
            decide_resident_placement(
                "terminal `lab`",
                None,
                Some(&home(Some(false), &["REPL `py`"]))
            ),
            ResidentPlacement::Acquire
        );
    }

    #[test]
    fn a_selector_acquires_when_absent_or_satisfied() {
        let selector = named("bgsrv-mac");
        assert_eq!(
            decide_resident_placement("terminal `lab`", Some(&selector), None),
            ResidentPlacement::Acquire
        );
        assert_eq!(
            decide_resident_placement(
                "terminal `lab`",
                Some(&selector),
                Some(&home(Some(true), &[]))
            ),
            ResidentPlacement::Acquire
        );
    }

    #[test]
    fn an_unanswerable_home_is_not_a_mismatch() {
        assert_eq!(
            decide_resident_placement(
                "terminal `lab`",
                Some(&named("bgsrv-mac")),
                Some(&home(None, &["REPL `py`"]))
            ),
            ResidentPlacement::Acquire
        );
    }

    #[test]
    fn an_idle_environment_on_the_wrong_machine_is_re_homed() {
        assert_eq!(
            decide_resident_placement(
                "terminal `lab`",
                Some(&named("bgsrv-mac")),
                Some(&home(Some(false), &[]))
            ),
            ResidentPlacement::Rehome {
                from: "bginf-halo".to_string()
            }
        );
    }

    #[test]
    fn a_live_process_on_the_wrong_machine_refuses_naming_it() {
        let ResidentPlacement::Refuse(refusal) = decide_resident_placement(
            "REPL `py`",
            Some(&named("bgsrv-mac")),
            Some(&home(Some(false), &["terminal `dev`"])),
        ) else {
            panic!("a live terminal on the wrong machine refuses");
        };
        assert_eq!(
            refusal,
            "REPL `py` was not started: terminal `dev` holds this job's environment on **bginf-halo**, which does not match **bgsrv-mac**. Stop it first, or create REPL `py` without `executor` to join it on **bginf-halo**. Nothing was started."
        );
    }

    #[test]
    fn an_unreadable_persisted_selector_is_an_error_not_an_unpinned_terminal() {
        assert!(resident_selector_from_row(Some("{\"name\":"))
            .unwrap_err()
            .contains("recorded `executor`"));
    }
}
