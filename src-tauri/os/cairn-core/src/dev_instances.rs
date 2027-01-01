use cairn_fleet::handle::ResidencyRoutesFleetExt as _;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_common::dev_instance_protocol::{
    DevInstanceLaunchControl, DevInstanceLaunchEvent, DevInstanceLaunchFailure,
    DevInstanceLaunchRequest, DevInstanceReadiness,
};
use cairn_common::executor_protocol::{
    CellOwnerRef, OwnerDeathPolicy, ProcessSandboxMode, RepositoryLocator, ResidencyAcquireRequest,
    ResidencyFootprint, ResidencyHolder, ResidencyOperation, ResidencyResult,
    ResidentProcessCwdRoot, ResidentProcessEvent, ResidentProcessEventKind, ResidentProcessIoMode,
    ResidentProcessKind, ResidentProcessSpec, ResidentProcessStatus, ResidentStreamFraming,
    ResourceReservation, ResourceReservationSource,
};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_db::turso::params;
use cairn_uri::CairnResource;
use tokio::sync::mpsc;

use crate::messages::delivery::{latest_run_for_job, queue_system_direct};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::services::GitClient;
use cairn_core_base::storage::RowExt;

pub mod home_owner;

#[doc(hidden)]
pub const PROCESS_KEY: &str = "dev-instance";
#[doc(hidden)]
pub const RUNTIME_ENTRYPOINT: &str = "scripts/dev-instance-runtime.ts";
const READY_MARKER: &str = "CAIRN_DEV_INSTANCE_READY=";
// WHY: The 14.15 GiB cold process-tree peak on a 24 GiB Mac needs build headroom.
#[doc(hidden)]
pub const NATIVE_DEV_MEMORY_BYTES: u64 = 18 * 1024 * 1024 * 1024;
#[doc(hidden)]
pub const LEASE_TIMEOUT_MS: u64 = 30_000;
#[doc(hidden)]
pub const RECLAIM_GRACE_MS: u64 = 10_000;
const RENEW_INTERVAL: Duration = Duration::from_secs(10);

pub async fn sync_live_branch_instances(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    new_tip: &str,
) -> Vec<String> {
    let fences = live_branch_instance_fences(orch.fleet.snapshot(), project_id, branch);

    let mut failures = Vec::new();
    for fence in fences {
        let result = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::RefreshCheckout {
                    fence: fence.clone(),
                    base_commit: new_tip.to_string(),
                    require_clean: true,
                    hold_for_terminal_command: false,
                },
            )
            .await;
        if let ResidencyResult::Failed {
            kind, diagnostic, ..
        } = result
        {
            let state = if kind
                == cairn_common::executor_protocol::ResidencyFailureKind::InvalidState
                && diagnostic.contains("dirty checkout")
            {
                "dirty tree"
            } else if kind == cairn_common::executor_protocol::ResidencyFailureKind::InvalidState {
                "checkout conflict"
            } else {
                "executor unavailable"
            };
            let message = format!(
                "⛔ BLOCKING [Dev instance sync: {state}] The live dev instance for `{branch}` could not advance to `{new_tip}` and may still be serving stale code. The running process was left intact. Exact diagnostic: {diagnostic}"
            );
            log::error!("{message}");
            notify_branch_owner(orch, project_id, branch, &message).await;
            failures.push(message);
        }
    }

    failures
}

#[doc(hidden)]
pub fn orphan_dev_runner_candidates(
    processes: Vec<DevRunnerProcess>,
    terminal: &HashSet<String>,
    protected: &HashSet<String>,
    current_pid: u32,
) -> Vec<DevRunnerProcess> {
    processes
        .into_iter()
        .filter(|process| {
            process.pid != current_pid
                && terminal.contains(&process.branch_key)
                && !protected.contains(&process.branch_key)
        })
        .collect()
}

// WHY: a branch with live work in any database, or a live dev residency, stays
// protected even when another replica holds an older terminal record for it.
#[cfg(unix)]
pub async fn sweep_terminal_dev_runners(orch: &Orchestrator) -> Result<usize, String> {
    let mut terminal = HashSet::new();
    let mut protected = HashSet::new();
    let mut job_branches = std::collections::HashMap::new();
    for db in orch.db.all_dbs().await {
        let rows: Vec<(String, String, String)> = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT j.id, j.branch, i.status
                             FROM jobs j
                             JOIN issues i ON i.id = j.issue_id
                             WHERE j.branch IS NOT NULL AND j.branch != ''",
                            (),
                        )
                        .await?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next().await? {
                        out.push((row.text(0)?, row.text(1)?, row.text(2)?));
                    }
                    Ok(out)
                })
            })
            .await
            .map_err(|error| format!("load dev-runner owners: {error}"))?;
        for (job_id, branch, status) in rows {
            let key = stable_branch_key(&branch);
            job_branches.insert(job_id, key.clone());
            if matches!(status.as_str(), "merged" | "closed" | "done") {
                terminal.insert(key);
            } else {
                protected.insert(key);
            }
        }
    }
    for cell in orch.fleet.snapshot().cells {
        if let Some(residency) = cell.residency {
            match residency.holder {
                ResidencyHolder::DevInstance { .. } => {
                    if let Some(selector) = residency.selector {
                        protected.insert(stable_branch_key(&selector));
                    }
                }
                ResidencyHolder::Job { job_id } => {
                    if let Some(key) = job_branches.get(&job_id) {
                        protected.insert(key.clone());
                    }
                }
                _ => {}
            }
        }
    }

    let candidates = orphan_dev_runner_candidates(
        dev_runner_processes()?,
        &terminal,
        &protected,
        std::process::id(),
    );
    let mut reaped = 0;
    let mut failures = Vec::new();
    for candidate in candidates {
        let pid = candidate.pid;
        let key = &candidate.branch_key;
        if !dev_runner_identity_is_current(&candidate)? {
            reaped += 1;
            continue;
        }
        let Some(target) = cairn_common::process_identity::signalable_pid(pid) else {
            failures.push(format!(
                "orphan dev runner {pid} ({key}) names no single process"
            ));
            continue;
        };
        match nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(target),
            nix::sys::signal::Signal::SIGTERM,
        ) {
            Ok(()) => {}
            Err(nix::errno::Errno::ESRCH) => {
                reaped += 1;
                continue;
            }
            Err(error) => {
                failures.push(format!("stop orphan dev runner {pid} ({key}): {error}"));
                continue;
            }
        }
        for _ in 0..50 {
            if !dev_runner_identity_is_current(&candidate)? {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if dev_runner_identity_is_current(&candidate)? {
            failures.push(format!(
                "orphan dev runner {pid} ({key}) remained alive after SIGTERM"
            ));
            continue;
        }
        reaped += 1;
    }
    if failures.is_empty() {
        Ok(reaped)
    } else {
        Err(format!(
            "legacy dev-runner sweep was not fully verified (reaped {reaped}): {}",
            failures.join("; ")
        ))
    }
}

#[cfg(not(unix))]
pub async fn sweep_terminal_dev_runners(_orch: &Orchestrator) -> Result<usize, String> {
    Ok(0)
}

#[cfg(unix)]
fn dev_runner_identity_is_current(candidate: &DevRunnerProcess) -> Result<bool, String> {
    Ok(dev_runner_processes()?
        .into_iter()
        .any(|process| process == *candidate))
}

#[cfg(unix)]
fn dev_runner_processes() -> Result<Vec<DevRunnerProcess>, String> {
    let output = cairn_common::spawn::command("ps")
        .args(["-axo", "pid=,lstart=,command="])
        .output()
        .map_err(|error| format!("enumerate development runners: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "enumerate development runners: ps exited with {}",
            output.status
        ));
    }
    Ok(parse_dev_runner_processes(&String::from_utf8_lossy(
        &output.stdout,
    )))
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct DevRunnerProcess {
    pub pid: u32,
    pub started_at: String,
    pub branch_key: String,
}

#[doc(hidden)]
pub fn parse_dev_runner_processes(output: &str) -> Vec<DevRunnerProcess> {
    output
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let pid = fields.next()?.parse().ok()?;
            let started_at = (0..5)
                .map(|_| fields.next())
                .collect::<Option<Vec<_>>>()?
                .join(" ");
            let executable = fields.next()?;
            (fields.next() == Some("run")).then_some(())?;
            let components: Vec<_> = Path::new(executable).components().collect();
            let branch = components.windows(3).find_map(|parts| {
                (parts[0].as_os_str() == ".cairn-dev-target" && parts[1].as_os_str() == "branches")
                    .then(|| parts[2].as_os_str().to_string_lossy().into_owned())
            })?;
            let target = components.windows(2).any(|parts| {
                parts[0].as_os_str() == branch.as_str() && parts[1].as_os_str() == "target"
            });
            (target
                && Path::new(executable)
                    .file_name()
                    .is_some_and(|name| name == "cairn-runner"))
            .then_some(DevRunnerProcess {
                pid,
                started_at,
                branch_key: branch,
            })
        })
        .collect()
}

pub async fn sweep_terminal_issue_instances(
    orch: &Orchestrator,
    executor_id: &str,
    generation: u64,
    mut inventory: cairn_common::executor_protocol::FleetSnapshot,
    active: impl Fn(&str) -> bool,
) -> Result<usize, String> {
    inventory.cells.retain(|cell| {
        cell.residency.as_ref().is_some_and(|residency| {
            matches!(residency.holder, ResidencyHolder::DevInstance { .. })
        })
    });
    if inventory.cells.is_empty() {
        return Ok(0);
    }
    let mut targets: std::collections::BTreeMap<String, (Vec<String>, Vec<String>)> =
        std::collections::BTreeMap::new();
    for db in orch.db.all_dbs().await {
        let rows: Vec<(String, String, Option<String>)> = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            concat!(
                                "SELECT j.id, j.project_id, j.branch
                             FROM jobs j
                             JOIN issues i ON i.id = j.issue_id
                             WHERE i.status IN (",
                                cairn_db::resolved_issue_statuses_sql!(),
                                ")"
                            ),
                            (),
                        )
                        .await?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next().await? {
                        out.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
                    }
                    Ok(out)
                })
            })
            .await
            .map_err(|error| format!("load terminal dev-instance owners: {error}"))?;
        for (job_id, project_id, branch) in rows {
            let target = targets.entry(project_id).or_default();
            if !target.0.contains(&job_id) {
                target.0.push(job_id);
            }
            if let Some(branch) = branch.filter(|branch| !branch.is_empty()) {
                if !target.1.contains(&branch) {
                    target.1.push(branch);
                }
            }
        }
    }

    let mut released = 0;
    for (project_id, (job_ids, branches)) in targets {
        let fences = issue_instance_fences(inventory.clone(), &project_id, &job_ids, &branches);
        let mut failures = Vec::new();
        for fence in fences {
            let ResidencyHolder::DevInstance { instance_id } = &fence.holder else {
                continue;
            };
            if active(instance_id)
                || !orch
                    .fleet
                    .dev_sweep_can_release(executor_id, generation, &fence)
            {
                continue;
            }
            let holder = fence.holder.clone();
            match cairn_fleet::residency::release(orch, &fence).await {
                Ok(()) => released += 1,
                Err(diagnostic) => failures.push(format!("{holder:?}: {diagnostic}")),
            }
        }
        if !failures.is_empty() {
            return Err(format!(
                "startup dev-instance sweep was not verified: {}",
                failures.join("; ")
            ));
        }
    }
    Ok(released)
}

#[doc(hidden)]
pub fn issue_instance_fences(
    snapshot: cairn_common::executor_protocol::FleetSnapshot,
    project_id: &str,
    job_ids: &[String],
    branches: &[String],
) -> Vec<cairn_common::executor_protocol::ResidencyFence> {
    let job_ids: HashSet<&str> = job_ids.iter().map(String::as_str).collect();
    let branches: HashSet<&str> = branches.iter().map(String::as_str).collect();
    snapshot
        .cells
        .into_iter()
        .filter_map(|cell| {
            let residency = cell.residency?;
            if cell.project_id != project_id
                || !matches!(residency.holder, ResidencyHolder::DevInstance { .. })
            {
                return None;
            }
            let owned = residency
                .owner_ref
                .as_ref()
                .and_then(|owner| owner.job_id.as_deref())
                .map(|job_id| job_ids.contains(job_id))
                .unwrap_or_else(|| {
                    residency
                        .selector
                        .as_deref()
                        .is_some_and(|selector| branches.contains(selector))
                });
            owned.then_some(cairn_common::executor_protocol::ResidencyFence {
                holder: residency.holder,
                incarnation_id: residency.incarnation_id,
                cell_epoch: cell.cell_epoch,
            })
        })
        .collect()
}

pub(crate) async fn release_issue_instances(
    orch: &Orchestrator,
    project_id: &str,
    job_ids: &[String],
    branches: &[String],
) -> Result<(), String> {
    let fences = issue_instance_fences(orch.fleet.snapshot(), project_id, job_ids, branches);
    let mut failures = Vec::new();
    for fence in fences {
        let holder = fence.holder.clone();
        if let Err(diagnostic) = cairn_fleet::residency::release(orch, &fence).await {
            failures.push(format!("{holder:?}: {diagnostic}"));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "dev-instance teardown was not verified: {}",
            failures.join("; ")
        ))
    }
}

#[doc(hidden)]
pub fn live_branch_instance_fences(
    snapshot: cairn_common::executor_protocol::FleetSnapshot,
    project_id: &str,
    branch: &str,
) -> Vec<cairn_common::executor_protocol::ResidencyFence> {
    snapshot
        .cells
        .into_iter()
        .filter_map(|cell| {
            let residency = cell.residency?;
            let is_instance = matches!(residency.holder, ResidencyHolder::DevInstance { .. });
            (cell.project_id == project_id
                && is_instance
                && residency.selector.as_deref() == Some(branch))
            .then_some(cairn_common::executor_protocol::ResidencyFence {
                holder: residency.holder,
                incarnation_id: residency.incarnation_id,
                cell_epoch: cell.cell_epoch,
            })
        })
        .collect()
}

async fn notify_branch_owner(orch: &Orchestrator, project_id: &str, branch: &str, message: &str) {
    let project_id = project_id.to_string();
    let branch = branch.to_string();
    let job_id = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id FROM jobs WHERE project_id = ?1 AND branch = ?2 ORDER BY created_at DESC LIMIT 1",
                        params![project_id.as_str(), branch.as_str()],
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .ok()
        .flatten();
    if let Some(run_id) = job_id
        .as_deref()
        .and_then(|job| latest_run_for_job(&orch.db.local, job))
    {
        if let Err(error) = queue_system_direct(orch, &run_id, message, DeliveryUrgency::Steer) {
            log::error!(
                "could not notify dev instance owner after synchronization failure: {error}"
            );
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DevInstanceResolution {
    pub project_id: String,
    pub repository_path: PathBuf,
    pub selector: String,
    pub commit_id: String,
    pub owner_ref: Option<CellOwnerRef>,
}

pub async fn resolve_launch_coordinate(
    orch: &Orchestrator,
    request: &DevInstanceLaunchRequest,
) -> Result<DevInstanceResolution, DevInstanceLaunchFailure> {
    if request.project_id.trim().is_empty() {
        return Err(DevInstanceLaunchFailure::InvalidProject {
            diagnostic: "projectId must not be empty".into(),
        });
    }
    let project_id = request.project_id.clone();
    let row = orch
        .db
        .local
        .read(move |conn| {
            let project_id = project_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT repo_path, default_branch FROM projects WHERE id = ?1 LIMIT 1",
                        params![project_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((row.opt_text(0)?, row.opt_text(1)?)))
            })
        })
        .await
        .map_err(|error| DevInstanceLaunchFailure::InvalidProject {
            diagnostic: error.to_string(),
        })?
        .ok_or_else(|| DevInstanceLaunchFailure::ProjectNotFound {
            diagnostic: format!("no registered project has id '{}'", request.project_id),
        })?;
    let repository_path =
        row.0
            .map(PathBuf::from)
            .ok_or_else(|| DevInstanceLaunchFailure::InvalidProject {
                diagnostic: format!("project '{}' has no local repository", request.project_id),
            })?;
    let managed_store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repository_path);
    // WHY: the import writes local bookmarks, so it runs under the per-store lock; inside
    // another writer's rollback window it would be rewound (docs/jj-store.md).
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = managed_store.clone();
    let repository = repository_path.clone();
    let journal = cairn_core_base::routing::owning_db_for_project(&orch.db, &request.project_id)
        .await
        .map_err(|error| DevInstanceLaunchFailure::InvalidProject {
            diagnostic: error.to_string(),
        })?;
    let imported = {
        let store_guard = orch
            .acquire_jj_store_lock(
                &managed_store,
                crate::orchestrator::StoreLockClass::Foreground,
                "project store import: dev instance launch",
            )
            .await;
        // WHY: the bracket owns the guard on its own task, so a cancelled launcher cannot
        // release the writer exclusion while the import still runs.
        orch.bracket_store_mutation(store_guard, None, journal, &request.project_id, move || {
            cairn_core_base::jj::ensure_project_store(&jj, &store, &repository)
        })
        .await
        .map(|(_guard, ())| ())
    };
    imported.map_err(|diagnostic| DevInstanceLaunchFailure::InvalidProject {
        diagnostic: format!(
            "project '{}' is not ready to launch: {diagnostic}",
            request.project_id
        ),
    })?;

    let explicit = request
        .selector
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let (selector, coordinate) = match explicit {
        Some(selector) => {
            let selector =
                canonical_selector(orch, &request.project_id, selector, row.1.as_deref()).await?;
            (selector.clone(), selector)
        }
        None => {
            let git = orch.services.git.clone();
            let repository = repository_path.clone();
            let caller = request
                .checkout
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from);
            let (source, checkout) = tokio::task::spawn_blocking(move || {
                let source = caller
                    .and_then(|candidate| caller_checkout(git.as_ref(), &candidate, &repository))
                    .unwrap_or_else(|| repository.clone());
                let coordinate = live_checkout_coordinate(git.as_ref(), &source);
                (source, coordinate)
            })
            .await
            .map_err(|error| {
                DevInstanceLaunchFailure::WorkingCopyCoordinateUnproven {
                    diagnostic: format!("could not read the launching checkout: {error}"),
                }
            })?;
            let checkout = checkout.ok_or_else(|| {
                DevInstanceLaunchFailure::WorkingCopyCoordinateUnproven {
                    diagnostic: format!(
                        "nothing is checked out at {}; launch with --branch <selector>",
                        source.display()
                    ),
                }
            })?;
            let name = match checkout.branch {
                Some(branch) => branch,
                // WHY: provenance is asked before the store: an agent branch starts at its base's
                // tip, so the commit alone would name the base branch.
                None => {
                    match checkout_provenance_branch(orch, &request.project_id, &source).await {
                        Some(branch) => branch,
                        None => {
                            let jj = cairn_core_base::jj::environment(
                                &orch.jj_binary_path,
                                &orch.config_dir,
                            );
                            let store = managed_store.clone();
                            let commit = checkout.commit.clone();
                            let default_branch = row.1.clone();
                            tokio::task::spawn_blocking(move || {
                            branch_naming_commit(&jj, &store, &commit, default_branch.as_deref())
                        })
                        .await
                        .ok()
                        .flatten()
                        .ok_or_else(|| {
                            DevInstanceLaunchFailure::WorkingCopyCoordinateUnproven {
                                diagnostic: format!(
                                    "the checkout at {} is not on a branch, and no branch in this project names the commit it is on, so this launch has no instance to be; launch with --branch <selector>",
                                    source.display()
                                ),
                            }
                        })?
                        }
                    }
                }
            };
            (name, checkout.commit)
        }
    };

    let commit_id = cairn_vcs::resolve_coordinate(&managed_store, &coordinate)
        .await
        .map_err(|error| {
            if explicit.is_none() {
                return DevInstanceLaunchFailure::WorkingCopyCoordinateUnproven {
                    diagnostic: format!(
                        "the commit checked out at {} is not one this project can build; launch with --branch <selector>",
                        repository_path.display()
                    ),
                };
            }
            match error {
                cairn_vcs::CoordinateResolutionError::Invalid(_) => {
                    DevInstanceLaunchFailure::InvalidSelector {
                        diagnostic: format!("invalid selector '{coordinate}'"),
                    }
                }
                cairn_vcs::CoordinateResolutionError::Ambiguous(_) => {
                    DevInstanceLaunchFailure::AmbiguousSelector {
                        diagnostic: format!(
                            "selector '{coordinate}' resolves to more than one commit"
                        ),
                    }
                }
                other => DevInstanceLaunchFailure::SelectorNotFound {
                    diagnostic: format!("selector '{coordinate}' is not runner-resolvable: {other}"),
                },
            }
        })?;

    let git = orch.services.git.clone();
    let repository = repository_path.clone();
    let proven = {
        let selector = selector.clone();
        let commit_id = commit_id.clone();
        tokio::task::spawn_blocking(move || {
            prove_buildable_coordinate(git.as_ref(), &repository, &selector, &commit_id)
        })
        .await
        .map_err(|error| error.to_string())
    };
    proven
        .and_then(|proven| proven)
        .map_err(|diagnostic| DevInstanceLaunchFailure::UnbuildableCoordinate { diagnostic })?;

    let owner_ref = issue_owner_for_selector(orch, &request.project_id, &selector).await;
    Ok(DevInstanceResolution {
        project_id: request.project_id.clone(),
        repository_path,
        selector,
        commit_id,
        owner_ref,
    })
}

#[doc(hidden)]
pub async fn issue_owner_for_selector(
    orch: &Orchestrator,
    project_id: &str,
    selector: &str,
) -> Option<CellOwnerRef> {
    let owned_project = project_id.to_string();
    let owned_selector = selector.to_string();
    let row = orch
        .db
        .local
        .read(move |conn| {
            let project_id = owned_project.clone();
            let selector = owned_selector.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT p.key, j.node_name, i.number
                        FROM jobs j
                        JOIN projects p ON j.project_id = p.id
                        JOIN issues i ON j.issue_id = i.id
                        WHERE j.project_id = ?1 AND j.branch = ?2
                        ORDER BY j.created_at DESC
                        LIMIT 1
                        ",
                        params![project_id.as_str(), selector.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_i64(2)?.map(|value| value as i32),
                )))
            })
        })
        .await
        .ok()
        .flatten()?;
    Some(CellOwnerRef {
        project_id: project_id.to_string(),
        project_key: row.0,
        issue_number: Some(row.2?),
        // WHY: lease adoption keys off job_id, so naming the job would let a running job
        // move into the operator's instance.
        job_id: None,
        execution_seq: None,
        node_kind: row.1,
    })
}

#[doc(hidden)]
pub async fn canonical_selector(
    orch: &Orchestrator,
    project_id: &str,
    selector: &str,
    default_branch: Option<&str>,
) -> Result<String, DevInstanceLaunchFailure> {
    if selector == "main" {
        return Ok(default_branch.unwrap_or("main").to_string());
    }
    if !selector.starts_with("cairn://") {
        return Ok(selector.to_string());
    }
    let Some(CairnResource::Node {
        project,
        number,
        exec_seq,
        node_id,
    }) = cairn_uri::parse_uri(selector)
    else {
        return Err(DevInstanceLaunchFailure::InvalidSelector {
            diagnostic: format!(
                "'{selector}' is not a node URI; a Cairn selector names one node, as in cairn://p/CAIRN/3104/1/builder"
            ),
        });
    };
    let node = format!("{project}/{number}/{exec_seq}/{node_id}");
    let owned_project = project_id.to_string();
    let key = cairn_uri::canonical_project(project);
    let branch = orch
        .db
        .local
        .read(move |conn| {
            let project_id = owned_project.clone();
            let key = key.clone();
            let node_id = node_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT j.branch
                        FROM jobs j
                        JOIN issues i ON j.issue_id = i.id
                        JOIN projects p ON i.project_id = p.id
                        JOIN executions e ON j.execution_id = e.id
                        WHERE p.id = ?1 AND p.key = ?2 AND i.number = ?3 AND e.seq = ?4
                          AND j.parent_job_id IS NULL AND j.uri_segment = ?5
                        LIMIT 1
                        ",
                        params![
                            project_id.as_str(),
                            key.as_str(),
                            number,
                            exec_seq,
                            node_id.as_str()
                        ],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some(row.opt_text(0)?))
            })
        })
        .await
        .map_err(|error| DevInstanceLaunchFailure::InvalidProject {
            diagnostic: error.to_string(),
        })?;
    match branch {
        Some(Some(branch)) => Ok(branch),
        Some(None) => Err(DevInstanceLaunchFailure::SelectorNotFound {
            diagnostic: format!(
                "node {node} minted no branch of its own to build; launch with --branch <branch>"
            ),
        }),
        None => Err(DevInstanceLaunchFailure::SelectorNotFound {
            diagnostic: format!("this project has no node {node}"),
        }),
    }
}

#[doc(hidden)]
pub fn prove_buildable_coordinate(
    git: &dyn GitClient,
    repository_path: &Path,
    selector: &str,
    commit_id: &str,
) -> Result<(), String> {
    let present = git
        .run(
            repository_path,
            vec![
                "cat-file".into(),
                "-e".into(),
                format!("{commit_id}^{{commit}}"),
            ],
        )
        .map_err(|diagnostic| {
            format!(
                "could not read commit {commit_id} (selector '{selector}') from {}: {diagnostic}",
                repository_path.display()
            )
        })?;
    if !present.success {
        return Err(format!(
            "selector '{selector}' resolved to commit {commit_id}, which is not in the object database at {}",
            repository_path.display()
        ));
    }
    let carries_runtime = git
        .run(
            repository_path,
            vec![
                "cat-file".into(),
                "-e".into(),
                format!("{commit_id}:{RUNTIME_ENTRYPOINT}"),
            ],
        )
        .map_err(|diagnostic| {
            format!(
                "could not read {RUNTIME_ENTRYPOINT} at commit {commit_id} (selector '{selector}') in {}: {diagnostic}",
                repository_path.display()
            )
        })?;
    if !carries_runtime.success {
        return Err(format!(
            "selector '{selector}' resolved to commit {commit_id} in {}, which does not contain {RUNTIME_ENTRYPOINT}: that repository is not a checkout of the Cairn application",
            repository_path.display()
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CheckoutCoordinate {
    branch: Option<String>,
    commit: String,
}

async fn checkout_provenance_branch(
    orch: &Orchestrator,
    project_id: &str,
    checkout: &Path,
) -> Option<String> {
    let job_id = cell_job_for_checkout(&orch.fleet.snapshot().cells, project_id, checkout)?;
    let owned_project = project_id.to_string();
    orch.db
        .local
        .read(move |conn| {
            let project_id = owned_project.clone();
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT branch FROM jobs WHERE id = ?1 AND project_id = ?2 LIMIT 1",
                        params![job_id.as_str(), project_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                row.opt_text(0)
            })
        })
        .await
        .ok()
        .flatten()
        .map(|branch| branch.trim().to_string())
        .filter(|branch| !branch.is_empty())
}

#[doc(hidden)]
pub fn cell_job_for_checkout(
    cells: &[cairn_common::executor_protocol::PersistentCellState],
    project_id: &str,
    checkout: &Path,
) -> Option<String> {
    let real = |path: &Path| std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let checkout = real(checkout);
    cells.iter().find_map(|cell| {
        if cell.project_id != project_id || !checkout.starts_with(real(Path::new(&cell.path))) {
            return None;
        }
        match &cell.residency.as_ref()?.holder {
            ResidencyHolder::Job { job_id } => Some(job_id.clone()),
            _ => None,
        }
    })
}

fn branch_naming_commit(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    commit: &str,
    default_branch: Option<&str>,
) -> Option<String> {
    let mut bookmarks = cairn_core_base::jj::local_bookmarks_at(jj, store, commit).ok()?;
    bookmarks.sort();
    let default = default_branch
        .map(str::trim)
        .filter(|branch| !branch.is_empty());
    if let Some(default) = default {
        if bookmarks.iter().any(|bookmark| bookmark == default) {
            return Some(default.to_string());
        }
    }
    bookmarks.into_iter().next()
}

fn caller_checkout(
    git: &dyn GitClient,
    candidate: &Path,
    repository_path: &Path,
) -> Option<PathBuf> {
    let common_directory = |path: &Path| {
        git.rev_parse(
            path,
            vec![
                "--path-format=absolute".to_string(),
                "--git-common-dir".to_string(),
            ],
        )
        .ok()
        .map(|value| PathBuf::from(value.trim()))
        .and_then(|value| std::fs::canonicalize(value).ok())
    };
    let project = common_directory(repository_path)?;
    (common_directory(candidate)? == project).then(|| candidate.to_path_buf())
}

fn live_checkout_coordinate(
    git: &dyn GitClient,
    repository_path: &Path,
) -> Option<CheckoutCoordinate> {
    let commit = git
        .rev_parse(repository_path, vec!["HEAD".to_string()])
        .ok()
        .map(|commit| commit.trim().to_string())
        .filter(|commit| !commit.is_empty())?;
    let branch = git
        .current_branch(repository_path)
        .ok()
        .map(|branch| branch.trim().to_string())
        .filter(|branch| !branch.is_empty());
    Some(CheckoutCoordinate { branch, commit })
}

struct EventForwarder {
    sender: Mutex<Option<mpsc::UnboundedSender<ResidentProcessEvent>>>,
}

impl EventForwarder {
    fn send(&self, event: ResidentProcessEvent) {
        if let Ok(sender) = self.sender.lock() {
            if let Some(sender) = sender.as_ref() {
                let _ = sender.send(event);
            }
        }
    }

    fn close(&self) {
        if let Ok(mut sender) = self.sender.lock() {
            sender.take();
        }
    }
}

pub async fn run_launch_session(
    orch: Orchestrator,
    request: DevInstanceLaunchRequest,
    events: mpsc::UnboundedSender<DevInstanceLaunchEvent>,
    resolution: DevInstanceResolution,
    actor: home_owner::LaunchActor,
    mut controls: mpsc::UnboundedReceiver<DevInstanceLaunchControl>,
) {
    let _ = events.send(DevInstanceLaunchEvent::Resolved {
        selector: resolution.selector.clone(),
        commit_id: resolution.commit_id.clone(),
    });

    let overrides: Vec<_> = request
        .env
        .iter()
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    if let Err(diagnostic) = cairn_fleet::residency::refuse_runner_credentials(&orch, &overrides) {
        fail(
            &events,
            DevInstanceLaunchFailure::InvalidRequest { diagnostic },
        );
        return;
    }

    let branch_key = stable_branch_key(&resolution.selector);
    let holder = ResidencyHolder::DevInstance {
        instance_id: format!("{}:{branch_key}", resolution.project_id),
    };
    let previous = orch
        .fleet
        .residency_route_executor(&holder)
        .and_then(|executor_id| orch.fleet.routed_cell(&executor_id, &holder))
        .map(|cell| (cell.residency.incarnation_id, cell.cell_epoch));
    let _ = events.send(DevInstanceLaunchEvent::Acquiring);
    let acquire = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(ResidencyAcquireRequest {
                    dev_setup_memory_bytes: NATIVE_DEV_MEMORY_BYTES,
                    dev_home_actor: Some(actor),
                    explicit_executor_name: request.executor.clone(),
                    holder: holder.clone(),
                    owner_ref: resolution.owner_ref.clone(),
                    selector: Some(resolution.selector.clone()),
                    executor: None,
                    repository: RepositoryLocator::ColocatedPath {
                        project_id: resolution.project_id.clone(),
                        repository_id: resolution.project_id.clone(),
                        absolute_path: resolution.repository_path.to_string_lossy().into_owned(),
                    },
                    initial_base_commit: resolution.commit_id.clone(),
                    footprint: ResidencyFootprint {
                        memory_bytes: 0,
                        disk_growth_bytes: 8 * 1024 * 1024 * 1024,
                    },
                    death_policy: OwnerDeathPolicy {
                        heartbeat_timeout_ms: LEASE_TIMEOUT_MS,
                        reclaim_grace_ms: RECLAIM_GRACE_MS,
                    },
                    priority: CellPriority::AgentInteractive,
                    wait_horizon_unix_ms: cairn_fleet::purpose::default_wait_horizon_unix_ms(
                        &crate::config::settings::load_fleet(&orch.config_dir),
                    ),
                    waiting_since_unix_ms: unix_time_ms(),
                }),
            },
        )
        .await;
    let (fence, executor) = match acquire {
        ResidencyResult::State { ref cell } if cell.occupancy.live_processes().next().is_some() => {
            fail(
                &events,
                DevInstanceLaunchFailure::ConflictingLaunch {
                    diagnostic: "the native dev residency already has a live process".into(),
                },
            );
            return;
        }
        ResidencyResult::State { ref cell } => match cell.residency.as_ref() {
            Some(residency) => (
                cairn_common::executor_protocol::ResidencyFence {
                    holder,
                    incarnation_id: residency.incarnation_id.clone(),
                    cell_epoch: cell.cell_epoch,
                },
                orch.fleet.executor_name_for_text(&cell.executor_id),
            ),
            None => {
                fail(
                    &events,
                    DevInstanceLaunchFailure::LeaseUnavailable {
                        diagnostic: "acquisition returned a cell with no residency".into(),
                    },
                );
                return;
            }
        },
        ResidencyResult::Failed {
            kind,
            diagnostic,
            cell_outcome,
            ..
        } => {
            fail(
                &events,
                DevInstanceLaunchFailure::from_residency_failure(
                    kind,
                    diagnostic,
                    cell_outcome.map(|outcome| *outcome),
                ),
            );
            return;
        }
        other => {
            fail(
                &events,
                DevInstanceLaunchFailure::LeaseUnavailable {
                    diagnostic: format!("unexpected acquisition result: {other:?}"),
                },
            );
            return;
        }
    };
    let acquired_new = previous.as_ref().is_none_or(|(incarnation, epoch)| {
        *incarnation != fence.incarnation_id || *epoch != fence.cell_epoch
    });
    let _ = events.send(DevInstanceLaunchEvent::Acquired { executor });
    if let Err(diagnostic) =
        cairn_fleet::residency::refresh(&orch, &fence, &resolution.commit_id).await
    {
        fail(
            &events,
            DevInstanceLaunchFailure::LeaseUnavailable { diagnostic },
        );
        if acquired_new {
            let _ = cairn_fleet::residency::release(&orch, &fence).await;
        }
        return;
    }

    let (process_tx, mut process_rx) = mpsc::unbounded_channel();
    let forwarder = Arc::new(EventForwarder {
        sender: Mutex::new(Some(process_tx)),
    });
    let callback_forwarder = forwarder.clone();
    let callback_fence = fence.clone();
    let generation = Arc::new(AtomicU64::new(0));
    let callback_generation = generation.clone();
    let _events = orch.fleet.subscribe_resident_process_events(move |event| {
        let expected = callback_generation.load(Ordering::Acquire);
        if event.holder == callback_fence.holder
            && event.incarnation_id == callback_fence.incarnation_id
            && event.cell_epoch == callback_fence.cell_epoch
            && event.process_key == PROCESS_KEY
            && (expected == 0 || event.process_generation == expected)
        {
            callback_forwarder.send(event);
        }
    });

    let args = runtime_args(&resolution.selector, &request);
    let _ = events.send(DevInstanceLaunchEvent::Starting);
    let started = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: PROCESS_KEY.into(),
                kind: ResidentProcessKind::DevInstance {
                    source_terminal_session_id: request.source_terminal_session_id.clone(),
                },
                reservation: Some(ResourceReservation {
                    stated: None,
                    memory_bytes: NATIVE_DEV_MEMORY_BYTES,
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
                    args,
                    launch_command: None,
                    cwd: String::new(),
                    cwd_root: ResidentProcessCwdRoot::Checkout,
                    env: vec![("CAIRN_WORKTREE_BRANCH".into(), resolution.selector.clone())],
                    sandbox_mode: ProcessSandboxMode::Unconfined,
                    sandbox_policy: None,
                    runtime_assets: Vec::new(),
                    io: ResidentProcessIoMode::Pipe,
                    node_scratch: None,
                    relay: None,
                }),
            },
        )
        .await;
    let process_generation = match started {
        ResidencyResult::State { ref cell } => cell
            .occupancy
            .processes
            .get(PROCESS_KEY)
            .map(|process| process.generation),
        ResidencyResult::Failed {
            kind,
            diagnostic,
            cell_outcome,
            ..
        } => {
            fail(
                &events,
                DevInstanceLaunchFailure::from_residency_failure(
                    kind,
                    diagnostic,
                    cell_outcome.map(|outcome| *outcome),
                ),
            );
            None
        }
        other => {
            fail(
                &events,
                DevInstanceLaunchFailure::ProcessStart {
                    diagnostic: format!("unexpected process start result: {other:?}"),
                },
            );
            None
        }
    };
    let Some(process_generation) = process_generation else {
        if acquired_new {
            let _ = cairn_fleet::residency::release(&orch, &fence).await;
        }
        forwarder.close();
        return;
    };
    generation.store(process_generation, Ordering::Release);
    let _ = events.send(DevInstanceLaunchEvent::Running);

    let mut renew = tokio::time::interval(RENEW_INTERVAL);
    renew.tick().await;
    let mut stdout = Vec::new();
    loop {
        tokio::select! {
            control = controls.recv() => {
                let disconnected = matches!(
                    control,
                    Some(DevInstanceLaunchControl::ConnectionClosing) | None
                );
                if let Err(diagnostic) =
                    cairn_fleet::residency::stop(&orch, &fence, PROCESS_KEY).await
                {
                    fail(&events, DevInstanceLaunchFailure::LeaseLost { diagnostic });
                }
                if disconnected {
                    fail(
                        &events,
                        DevInstanceLaunchFailure::Cancelled {
                            diagnostic: "launch client disconnected".into(),
                        },
                    );
                }
                wait_for_stopped_process(
                    &mut process_rx,
                    &events,
                    &mut stdout,
                    process_generation,
                ).await;
                break;
            }
            _ = renew.tick() => {
                if let Err(diagnostic) = cairn_fleet::residency::renew(&orch, &fence).await {
                    fail(&events, DevInstanceLaunchFailure::LeaseLost { diagnostic });
                    let _ = cairn_fleet::residency::stop(&orch, &fence, PROCESS_KEY).await;
                    break;
                }
            }
            event = process_rx.recv() => {
                let Some(event) = event else { break; };
                if !is_current_process_generation(&event, process_generation) {
                    continue;
                }
                match event.event {
                    ResidentProcessEventKind::Output { sequence, stream, data } => {
                        let is_stdout = stream
                            == cairn_common::executor_protocol::ResidentProcessStream::Stdout;
                        let _ = events.send(DevInstanceLaunchEvent::Output {
                            sequence,
                            stream,
                            data: data.clone(),
                        });
                        if is_stdout {
                            stdout.extend_from_slice(&data);
                            emit_readiness(&events, &mut stdout);
                        }
                    }
                    ResidentProcessEventKind::State { status: ResidentProcessStatus::Exited { exit_code, restartable, executor_lost, .. } } => {
                        if executor_lost {
                            let _ = events.send(DevInstanceLaunchEvent::ExecutorLost { restartable });
                        } else {
                            let _ = events.send(DevInstanceLaunchEvent::Exited { exit_code, restartable });
                        }
                        break;
                    }
                    _ => {}
                }
            }
        }
    }
    forwarder.close();
    let _ = events.send(DevInstanceLaunchEvent::Releasing);
    match cairn_fleet::residency::release(&orch, &fence).await {
        Ok(()) => {
            let _ = events.send(DevInstanceLaunchEvent::Released);
        }
        Err(diagnostic) => fail(
            &events,
            DevInstanceLaunchFailure::ReleaseFailure { diagnostic },
        ),
    }
}

// WHY: overrides travel as arguments, not environment, so the runtime can apply them
// after computing the instance environment and refuse the ones it owns.
#[doc(hidden)]
pub fn runtime_args(selector: &str, request: &DevInstanceLaunchRequest) -> Vec<String> {
    let mut args = vec![
        RUNTIME_ENTRYPOINT.into(),
        "--branch".into(),
        selector.to_string(),
        "--seed".into(),
        request.seed.clone(),
    ];
    for (name, value) in &request.env {
        args.push("--env".into());
        args.push(format!("{name}={value}"));
    }
    args
}

async fn wait_for_stopped_process(
    process_rx: &mut mpsc::UnboundedReceiver<ResidentProcessEvent>,
    events: &mpsc::UnboundedSender<DevInstanceLaunchEvent>,
    stdout: &mut Vec<u8>,
    process_generation: u64,
) {
    let wait = async {
        while let Some(event) = process_rx.recv().await {
            if event.process_generation != process_generation {
                continue;
            }
            match event.event {
                ResidentProcessEventKind::Output {
                    sequence,
                    stream,
                    data,
                } => {
                    let is_stdout =
                        stream == cairn_common::executor_protocol::ResidentProcessStream::Stdout;
                    let _ = events.send(DevInstanceLaunchEvent::Output {
                        sequence,
                        stream,
                        data: data.clone(),
                    });
                    if is_stdout {
                        stdout.extend_from_slice(&data);
                        emit_readiness(events, stdout);
                    }
                }
                ResidentProcessEventKind::State {
                    status:
                        ResidentProcessStatus::Exited {
                            exit_code,
                            restartable,
                            executor_lost,
                            ..
                        },
                } => {
                    if executor_lost {
                        let _ = events.send(DevInstanceLaunchEvent::ExecutorLost { restartable });
                    } else {
                        let _ = events.send(DevInstanceLaunchEvent::Exited {
                            exit_code,
                            restartable,
                        });
                    }
                    return;
                }
                _ => {}
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(5), wait).await;
}

#[doc(hidden)]
pub fn emit_readiness(
    events: &mpsc::UnboundedSender<DevInstanceLaunchEvent>,
    buffer: &mut Vec<u8>,
) {
    while let Some(newline) = buffer.iter().position(|byte| *byte == b'\n') {
        let line = String::from_utf8_lossy(&buffer[..newline]);
        if let Some(json) = line.trim().strip_prefix(READY_MARKER) {
            if let Ok(readiness) = serde_json::from_str::<DevInstanceReadiness>(json) {
                let _ = events.send(DevInstanceLaunchEvent::Ready { readiness });
            }
        }
        buffer.drain(..=newline);
    }
    if buffer.len() > 64 * 1024 {
        buffer.clear();
    }
}

#[doc(hidden)]
pub fn is_current_process_generation(event: &ResidentProcessEvent, expected: u64) -> bool {
    event.process_generation == expected
}

#[doc(hidden)]
pub fn stable_branch_key(selector: &str) -> String {
    let mut key = selector
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect::<String>();
    while key.contains("--") {
        key = key.replace("--", "-");
    }
    let key = key.trim_matches('-');
    if key.is_empty() {
        "default".into()
    } else {
        key.chars().take(48).collect()
    }
}

pub fn launch_session_key(resolution: &DevInstanceResolution) -> String {
    format!(
        "{}:{}",
        resolution.project_id,
        stable_branch_key(&resolution.selector)
    )
}

fn fail(events: &mpsc::UnboundedSender<DevInstanceLaunchEvent>, failure: DevInstanceLaunchFailure) {
    let _ = events.send(DevInstanceLaunchEvent::Failed { failure });
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// WHY: a ticket is deliberately not a registered secret: it carries no authority past
// one connection, and the launch-ticket write's answer must carry it.
pub mod launch_ticket {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, Instant};

    use cairn_common::wire_vocabulary::ResidentRelayId;
    use sha2::{Digest, Sha256};

    const LIFETIME: Duration = Duration::from_secs(60);

    struct Ticket {
        issuer: Issuer,
        issued_at: Instant,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Issuer {
        Run(String),
        Terminal(TerminalIssuer),
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct TerminalIssuer {
        pub relay_id: ResidentRelayId,
        pub uri: String,
        pub created_by_run_id: Option<String>,
    }

    fn book() -> &'static Mutex<HashMap<[u8; 32], Ticket>> {
        static BOOK: OnceLock<Mutex<HashMap<[u8; 32], Ticket>>> = OnceLock::new();
        BOOK.get_or_init(Default::default)
    }

    fn digest(token: &str) -> [u8; 32] {
        Sha256::digest(token.as_bytes()).into()
    }

    pub fn issue(issuer: Issuer) -> String {
        let token = format!("dev-launch-{}", uuid::Uuid::new_v4().simple());
        let mut book = book().lock().unwrap_or_else(|e| e.into_inner());
        book.retain(|_, ticket| ticket.issued_at.elapsed() < LIFETIME);
        book.insert(
            digest(&token),
            Ticket {
                issuer,
                issued_at: Instant::now(),
            },
        );
        token
    }

    pub fn redeem(token: &str) -> Option<Issuer> {
        let ticket = book()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&digest(token))?;
        (ticket.issued_at.elapsed() < LIFETIME).then_some(ticket.issuer)
    }

    pub fn admit(orch: &crate::orchestrator::Orchestrator, token: &str) -> Result<Issuer, String> {
        let issuer = redeem(token)
            .ok_or_else(|| "This is not a live dev-instance launch ticket".to_string())?;
        let ended = match &issuer {
            Issuer::Run(run_id) => orch
                .run_bearers
                .run_is_revoked(run_id)
                .then(|| format!("run {run_id}, which has finalized")),
            Issuer::Terminal(terminal) => {
                (!orch.fleet.resident_relays().is_live(&terminal.relay_id))
                    .then(|| format!("terminal {}, which has ended", terminal.uri))
            }
        };
        match ended {
            Some(ended) => Err(format!("this launch ticket was issued to {ended}")),
            None => Ok(issuer),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_ticket_admits_once_and_names_its_issuer() {
            let run = || Issuer::Run("run-a".to_string());
            let ticket = issue(run());
            assert_eq!(redeem(&ticket), Some(run()));
            assert_eq!(redeem(&ticket), None);
            assert_eq!(redeem("dev-launch-never-issued"), None);
        }

        #[test]
        fn of_concurrent_presentations_one_wins() {
            let ticket = issue(Issuer::Run("run-a".to_string()));
            let barrier = std::sync::Barrier::new(8);
            let wins = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..8)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            redeem(&ticket).is_some()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| handle.join().unwrap())
                    .filter(|won| *won)
                    .count()
            });
            assert_eq!(wins, 1);
        }

        #[test]
        fn an_expired_ticket_is_refused() {
            let ticket = issue(Issuer::Run("run-a".to_string()));
            book()
                .lock()
                .unwrap()
                .get_mut(&digest(&ticket))
                .unwrap()
                .issued_at = Instant::now() - LIFETIME;
            assert_eq!(redeem(&ticket), None);
        }
    }
}
