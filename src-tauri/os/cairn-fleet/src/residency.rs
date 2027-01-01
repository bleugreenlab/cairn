use std::path::Path;

use cairn_common::executor_protocol::{
    CellOutcome, CellOwnerRef, ExecutorSelector, OwnerDeathPolicy, RepositoryLocator,
    ResidencyAcquireRequest, ResidencyFailureKind, ResidencyFence, ResidencyFootprint,
    ResidencyHolder, ResidencyOperation, ResidencyResult, ScratchSyncEstimate,
};
use cairn_common::wire_vocabulary::CellPriority;

use crate::candidate::HostedWork;
use crate::handle::{ResidencyRoutesFleetExt as _, ResidencyRoutesFleetInternal2 as _};
use crate::host::{FleetHost, ResidencyHost};
use crate::placement::{classify_residency_failure, PlacementRefusal};
use crate::residency_store::HomePrices;
use cairn_core_base::storage::{LocalDb, RowExt};

type Fleet = crate::Fleet<()>;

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
        waiting_since_unix_ms: waiting_since_unix_ms.min(crate::unix_time_ms()),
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
        let output = cairn_common::git_command::git()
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
        waiting_since_unix_ms: crate::unix_time_ms(),
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn acquire_job_residency(
    orch: &dyn FleetHost,
    db: &LocalDb,
    job_id: &str,
    base_commit: &str,
    wait_horizon_unix_ms: u64,
    waiting_since_unix_ms: u64,
    selector: Option<&ExecutorSelector>,
    explicit_executor_name: Option<&str>,
    scratch_sync: Option<ScratchSyncEstimate>,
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
    prices.fenced_spawn = fenced_spawn;
    prices.hosted_work = Some(hosted_work);
    let fence = acquire_with_logging(orch.fleet(), orch.residency(), request, true, prices).await?;
    let _ = renew(orch, &fence).await;
    Ok(fence)
}

#[doc(hidden)]
pub async fn job_home_prices(
    orch: &dyn FleetHost,
    db: &LocalDb,
    holder: &ResidencyHolder,
    job_id: &str,
    scratch_sync: Option<ScratchSyncEstimate>,
) -> HomePrices {
    let home_affinity = (cairn_core_base::routing::job_owner(db, job_id).await
        == cairn_core_base::routing::JobOwner::Thread)
        .then(|| orch.fleet().thread_home_affinity(holder));
    HomePrices {
        home_affinity,
        scratch_sync,
        fenced_spawn: false,
        hosted_work: None,
    }
}

pub async fn job_residency_acquisition(
    orch: &dyn FleetHost,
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
                crate::unix_time_ms(),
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
    orch: &dyn FleetHost,
    repository_path: &Path,
    branch: &str,
) -> Result<String, String> {
    let host = orch.retain_for_dispatch();
    let repository_path = repository_path.to_path_buf();
    let branch = branch.to_string();
    tokio::task::spawn_blocking(move || {
        let jj = host.jj_environment();
        let store = host.residency().object_source_store(&repository_path);
        cairn_core_base::jj::bookmark_commit(&jj, &store, &branch).ok_or_else(|| {
            format!("logical branch `{branch}` does not resolve to a committed head")
        })
    })
    .await
    .map_err(|error| format!("logical branch resolution task failed: {error}"))?
}

pub async fn acquire(
    orch: &dyn FleetHost,
    request: ResidencyAcquireRequest,
    fenced_spawn: bool,
) -> Result<ResidencyFence, PlacementRefusal> {
    acquire_service_residency(orch.fleet(), orch.residency(), request, fenced_spawn, true).await
}

pub async fn acquire_terminal_home(
    orch: &dyn FleetHost,
    request: ResidencyAcquireRequest,
    fenced_spawn: bool,
) -> ResidencyResult {
    let prices = HomePrices {
        fenced_spawn,
        ..HomePrices::default()
    };
    orch.fleet()
        .acquire_priced_home(orch.residency(), request, prices)
        .await
}

#[doc(hidden)]
pub async fn acquire_service_residency(
    fleet: &Fleet,
    ports: &dyn ResidencyHost,
    request: ResidencyAcquireRequest,
    fenced_spawn: bool,
    log_failure: bool,
) -> Result<ResidencyFence, PlacementRefusal> {
    let prices = HomePrices {
        fenced_spawn,
        ..HomePrices::default()
    };
    acquire_with_logging(fleet, ports, request, log_failure, prices).await
}

async fn acquire_with_logging(
    fleet: &Fleet,
    ports: &dyn ResidencyHost,
    request: ResidencyAcquireRequest,
    log_failure: bool,
    prices: HomePrices,
) -> Result<ResidencyFence, PlacementRefusal> {
    let holder = request.holder.clone();
    let result = fleet.acquire_priced_home(ports, request, prices).await;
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
                fleet.residency_link_restoration(&holder),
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
    fleet: &Fleet,
    ports: &dyn ResidencyHost,
    operation: ResidencyOperation,
    action: &str,
) -> Result<ResidencyResult, String> {
    let result = fleet.operate_residency(ports, operation).await;
    match result {
        ResidencyResult::State { .. } | ResidencyResult::Released { .. } => Ok(result),
        other => Err(format!("execution environment {action} failed: {other:?}")),
    }
}

pub async fn refresh(
    orch: &dyn FleetHost,
    fence: &ResidencyFence,
    commit: &str,
) -> Result<(), String> {
    refreshed_cell(orch, fence, commit).await.map(|_| ())
}

pub async fn refreshed_cell(
    orch: &dyn FleetHost,
    fence: &ResidencyFence,
    commit: &str,
) -> Result<cairn_common::executor_protocol::PersistentCellState, String> {
    match operation(
        orch.fleet(),
        orch.residency(),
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

pub async fn renew(orch: &dyn FleetHost, fence: &ResidencyFence) -> Result<(), String> {
    renew_with_ports(orch.fleet(), orch.residency(), fence).await
}

pub async fn renew_with_ports(
    fleet: &Fleet,
    ports: &dyn ResidencyHost,
    fence: &ResidencyFence,
) -> Result<(), String> {
    operation(
        fleet,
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
    fleet: &Fleet,
    ports: &dyn ResidencyHost,
    operation: ResidencyOperation,
    action: &str,
) -> Result<(), String> {
    match fleet.operate_residency(ports, operation).await {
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
    orch: &dyn FleetHost,
    fence: &ResidencyFence,
    process_key: &str,
) -> Result<(), String> {
    stop_with_ports(orch.fleet(), orch.residency(), fence, process_key).await
}

pub async fn stop_with_ports(
    fleet: &Fleet,
    ports: &dyn ResidencyHost,
    fence: &ResidencyFence,
    process_key: &str,
) -> Result<(), String> {
    teardown(
        fleet,
        ports,
        ResidencyOperation::StopProcess {
            fence: fence.clone(),
            process_key: process_key.to_string(),
        },
        "process stop",
    )
    .await
}

pub async fn release(orch: &dyn FleetHost, fence: &ResidencyFence) -> Result<(), String> {
    release_with_ports(orch.fleet(), orch.residency(), fence).await
}

pub async fn release_with_ports(
    fleet: &Fleet,
    ports: &dyn ResidencyHost,
    fence: &ResidencyFence,
) -> Result<(), String> {
    teardown(
        fleet,
        ports,
        ResidencyOperation::Release {
            fence: fence.clone(),
        },
        "release",
    )
    .await
}

pub async fn rollback(orch: &dyn FleetHost, fence: &ResidencyFence, process_key: &str) {
    orch.fleet()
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
#[doc(hidden)]
pub struct ResidentHome {
    pub executor_name: String,
    pub satisfies_selector: Option<bool>,
    pub fence_gap: Option<String>,
    pub live: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum ResidentPlacement {
    Acquire,
    Rehome { from: String },
    Refuse(String),
}

#[doc(hidden)]
pub fn decide_resident_placement(
    surface: &str,
    selector: Option<&ExecutorSelector>,
    home: Option<&ResidentHome>,
) -> ResidentPlacement {
    let Some(home) = home else {
        return ResidentPlacement::Acquire;
    };
    let selector = selector.filter(|selector| !selector.is_empty());
    let mismatched = selector.filter(|_| home.satisfies_selector == Some(false));
    if mismatched.is_none() && home.fence_gap.is_none() {
        return ResidentPlacement::Acquire;
    }
    // WHY: releasing the home would only lose it, because the named machine is the one that
    // cannot fence.
    if let (None, Some(gap), Some(_)) = (
        mismatched,
        &home.fence_gap,
        selector.and_then(|selector| selector.name.as_ref()),
    ) {
        return ResidentPlacement::Refuse(format!(
            "{surface} was not started: it must run inside a fence, and **{machine}** can't fence it: {gap}. Name another machine, or ask the operator to allow this one in {setting}. Nothing was started.",
            machine = home.executor_name,
            setting = crate::unfenced::SETTING,
        ));
    }
    if home.live.is_empty() {
        return ResidentPlacement::Rehome {
            from: home.executor_name.clone(),
        };
    }
    let (holders, verb, pronoun) = match home.live.as_slice() {
        [only] => (only.clone(), "holds", "it"),
        many => (many.join(", "), "hold", "them"),
    };
    let Some(selector) = mismatched else {
        return ResidentPlacement::Refuse(format!(
            "{surface} was not started: it must run inside a fence, and {holders} {verb} this job's environment on **{machine}**, which can't fence it: {gap}. Stop {pronoun} first, so the environment can move to a machine that can, or ask the operator to allow **{machine}** in {setting}. Nothing was started.",
            machine = home.executor_name,
            setting = crate::unfenced::SETTING,
            gap = home.fence_gap.as_deref().unwrap_or_default(),
        ));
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
    orch: &dyn FleetHost,
    db: &LocalDb,
    holder: &ResidencyHolder,
    job_id: Option<&str>,
    selector: Option<&ExecutorSelector>,
    fenced_spawn: bool,
    surface: &str,
) -> Result<Option<String>, String> {
    let selector = selector.filter(|selector| !selector.is_empty());
    if selector.is_none() && !fenced_spawn {
        return Ok(None);
    }
    let home = match orch.fleet().residency_route_executor(holder) {
        None => None,
        Some(executor_id) => {
            let satisfies_selector = selector.and_then(|selector| {
                orch.fleet()
                    .recorded_executor_satisfies_selector(&executor_id, selector)
            });
            let fence_gap = fenced_spawn
                .then(|| orch.fleet().fence_gap(&executor_id))
                .flatten();
            let live = if satisfies_selector == Some(false) || fence_gap.is_some() {
                resident_occupants(orch, db, holder, job_id).await
            } else {
                Vec::new()
            };
            Some(ResidentHome {
                executor_name: orch.fleet().executor_name_for_text(&executor_id),
                satisfies_selector,
                fence_gap,
                live,
            })
        }
    };
    match decide_resident_placement(surface, selector, home.as_ref()) {
        ResidentPlacement::Acquire => Ok(None),
        ResidentPlacement::Refuse(refusal) => Err(refusal),
        ResidentPlacement::Rehome { from } => {
            if let Some(fence) = orch.fleet().residency_fence(holder) {
                release(orch, &fence).await.map_err(|error| {
                    format!("{surface} was not started: this job's environment on **{from}** could not be released to move it ({error}). Nothing was started.")
                })?;
            }
            tracing::info!(
                %holder,
                from = %from,
                wanted = %selector.map(ExecutorSelector::describe).unwrap_or_default(),
                fenced_spawn,
                "{surface} can't run on its environment's host, which doesn't match the named machine or can't fence it, and nothing live held the environment there, so it is re-homed"
            );
            Ok(Some(from))
        }
    }
}

pub fn verify_resident_landing(
    orch: &dyn FleetHost,
    holder: &ResidencyHolder,
    selector: Option<&ExecutorSelector>,
    surface: &str,
) -> Result<Option<String>, String> {
    let Some(executor_id) = orch.fleet().residency_route_executor(holder) else {
        return Ok(None);
    };
    let machine = orch.fleet().executor_name_for_text(&executor_id);
    if let Some(selector) = selector.filter(|selector| !selector.is_empty()) {
        if orch
            .fleet()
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
    pub unfenced: Option<crate::unfenced::UnfencedMachine>,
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
        if let Some(unfenced) = &self.unfenced {
            text.push_str(&format!(". {}", unfenced.note()));
        }
        text
    }
}

#[doc(hidden)]
pub const CALLBACK_URL_ENV: &str = "CAIRN_CALLBACK_URL";
#[doc(hidden)]
pub const MCP_SECRET_ENV: &str = "CAIRN_MCP_SECRET";

pub fn route_resident_callbacks(
    orch: &dyn FleetHost,
    holder: &ResidencyHolder,
    process_key: &str,
    owner_job: Option<&str>,
    run_id: Option<&str>,
    env: Vec<(String, String)>,
) -> Result<RoutedResidentEnv, String> {
    let placed = orch.fleet().residency_route_executor(holder);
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
) -> crate::resident_relay::RegisteredAuthority {
    use crate::resident_relay::RegisteredAuthority;
    match owner_job {
        Some(job_id) => RegisteredAuthority::Job {
            job_id: job_id.to_string(),
        },
        None => RegisteredAuthority::Run {
            run_id: run_id.map(str::to_string),
        },
    }
}

pub fn route_resident_callbacks_on(
    orch: &dyn FleetHost,
    placed: Option<&str>,
    holder: &ResidencyHolder,
    process_key: &str,
    authority: crate::resident_relay::RegisteredAuthority,
    mut env: Vec<(String, String)>,
) -> Result<RoutedResidentEnv, String> {
    let executor_id = match placed {
        Some(executor_id) => executor_id.to_string(),
        None => orch.fleet().job_home_executor(holder).ok_or_else(|| {
            "no executor is connected to relay this process's callbacks to the runner".to_string()
        })?,
    };
    env.retain(|(name, _)| name != CALLBACK_URL_ENV && name != MCP_SECRET_ENV);
    let minted =
        orch.fleet()
            .resident_relays()
            .register(&executor_id, holder, process_key, authority);
    if let Some(capability) = minted.capability {
        env.push((MCP_SECRET_ENV.to_string(), capability));
    }
    if let Err(refusal) = refuse_runner_credentials(orch, &env) {
        orch.fleet()
            .resident_relays()
            .revoke(&minted.grant.relay_id);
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

pub fn refuse_runner_credentials(
    orch: &dyn FleetHost,
    env: &[(String, String)],
) -> Result<(), String> {
    let secret = orch.runner_secret();
    let runner_url = orch.runner_callback_url();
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

pub fn refuse_runner_secret_in_start(
    process: &cairn_common::executor_protocol::ResidentProcessSpec,
    secret: Option<&str>,
) -> Result<(), String> {
    let Some(secret) = secret else {
        return Ok(());
    };
    match process
        .env
        .iter()
        .chain(&process.secret_env.0)
        .find(|(_, value)| value == secret)
    {
        Some((name, _)) => Err(format!(
            "refusing to start a process with this runner's MCP secret in `{name}`: the machine credential speaks for no run, so a process is given a relay capability of its own"
        )),
        None => Ok(()),
    }
}

pub fn parse_resident_selector(value: &serde_json::Value) -> Result<ExecutorSelector, String> {
    let selector: ExecutorSelector = serde_json::from_value(value.clone()).map_err(|_| {
        "payload.executor takes `name` (one machine, as cairn://executors lists it) or `os` (any machine on that platform), optionally with `arch` and `requiredToolchains`".to_string()
    })?;
    if selector.requires_macos_nested_sandbox_write || selector.containment.is_some() {
        return Err(
            "payload.executor takes `name`, `os`, `arch`, and `requiredToolchains` only"
                .to_string(),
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

pub fn residency_machine_name(orch: &dyn FleetHost, holder: &ResidencyHolder) -> Option<String> {
    orch.fleet()
        .residency_route_executor(holder)
        .map(|executor_id| orch.fleet().executor_name_for_text(&executor_id))
}

async fn resident_occupants(
    orch: &dyn FleetHost,
    db: &LocalDb,
    holder: &ResidencyHolder,
    job_id: Option<&str>,
) -> Vec<String> {
    let mut live = match job_id {
        Some(job_id) => job_live_processes(orch, db, job_id, false).await,
        None => Vec::new(),
    };
    if let Some(occupancy) = orch.fleet().residency_occupancy(holder) {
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

pub async fn job_live_processes(
    orch: &dyn FleetHost,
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
            orch.resident_repl_slugs(job_id)
                .into_iter()
                .map(|slug| format!("REPL `{slug}`")),
        )
        .collect()
}
