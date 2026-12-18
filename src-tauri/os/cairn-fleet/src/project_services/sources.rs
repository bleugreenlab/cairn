use super::{
    boot::{boot, detached, install, replace, ServiceRestartHost},
    calls::retire,
    declaration::StartPolicy,
    schedule::{self, ScheduleHost},
    state::{Cell, ServiceRef, ServiceSupervisor},
    types::{ServiceState, ServiceStatus},
};
use super::{declaration::ServiceSource, pack_source::PackServiceSource, ServiceOwner};
use async_trait::async_trait;
use std::collections::HashMap;
use std::{path::Path, sync::atomic::Ordering, sync::Arc, time::Instant};

#[async_trait]
pub trait ServiceSourceHost: Send + Sync {
    fn config_dir(&self) -> &Path;
    async fn open_project_source(&self, project_id: &str)
        -> Result<Arc<dyn ServiceSource>, String>;
    async fn open_thread_source(
        &self,
        project_id: &str,
        owner: &ServiceOwner,
    ) -> Result<Arc<dyn ServiceSource>, String>;
    fn open_pack_source(
        &self,
        packs: Vec<(String, Arc<dyn ServiceSource>)>,
        pack: &str,
        machine: &str,
    ) -> Result<Arc<dyn ServiceSource>, String>;
}

/// Opens one owner's service packages.
#[async_trait]
pub trait SourceProvider: Send + Sync {
    async fn open(
        &self,
        host: &dyn ServiceSourceHost,
        project_id: &str,
        owner: &ServiceOwner,
    ) -> Result<Arc<dyn ServiceSource>, String>;

    /// Every installed pack's service source, by pack id.
    fn packs(&self, host: &dyn ServiceSourceHost) -> Vec<(String, Arc<dyn ServiceSource>)> {
        PackServiceSource::installed(host.config_dir())
            .into_iter()
            .map(|source| {
                (
                    source.pack().to_string(),
                    Arc::new(source) as Arc<dyn ServiceSource>,
                )
            })
            .collect()
    }
}

/// The production sources: the project's selected committed configuration
/// source, a thread's own store, or an installed pack.
pub struct OwnerSources;

#[async_trait]
impl SourceProvider for OwnerSources {
    async fn open(
        &self,
        host: &dyn ServiceSourceHost,
        project_id: &str,
        owner: &ServiceOwner,
    ) -> Result<Arc<dyn ServiceSource>, String> {
        match owner {
            ServiceOwner::Project => host.open_project_source(project_id).await,
            ServiceOwner::Thread { .. } => host.open_thread_source(project_id, owner).await,
            ServiceOwner::Pack { pack, machine, .. } => {
                host.open_pack_source(self.packs(host), pack, machine)
            }
        }
    }
}

#[async_trait]
pub trait ApplySourceHost: ServiceSourceHost + ServiceRestartHost + ScheduleHost {
    async fn project_service_key(&self, project_id: &str) -> Result<String, String>;
}

/// Apply an owner's current source to every service it declares or this
/// runner runs for it: the one place a source change becomes starts,
/// replacements, and stops.
///
/// `deploy` names a service whose write this change is. A thread's write is
/// its deploy, so that service starts if it is idle, whatever its start
/// policy, unless it was stopped explicitly. A serving service is replaced
/// either way.
pub async fn apply(
    host: &impl ApplySourceHost,
    supervisor: &ServiceSupervisor,
    project_id: &str,
    owner: &ServiceOwner,
    reason: &str,
    deploy: Option<&str>,
) {
    let apply_lock = supervisor
        .source_apply
        .lock()
        .unwrap()
        .entry((project_id.to_string(), owner.key().to_string()))
        .or_default()
        .clone();
    let _apply = apply_lock.lock().await;
    let source = match supervisor.sources().open(host, project_id, owner).await {
        Ok(source) => source,
        Err(error) => {
            tracing::warn!(%error, project_id, "could not read project services");
            return;
        }
    };
    let key = match host.project_service_key(project_id).await {
        Ok(key) => key,
        Err(error) => {
            tracing::warn!(%error, project_id, "could not resolve a project key for services");
            return;
        }
    };
    let listing_source = source.clone();
    let listings = match tokio::task::spawn_blocking(move || listing_source.list()).await {
        Ok(Ok(listings)) => listings,
        Ok(Err(error)) => {
            tracing::warn!(%error, project_id, "could not list project services");
            return;
        }
        Err(error) => {
            tracing::warn!(%error, project_id, "service listing task failed");
            return;
        }
    };
    // (start policy, whether it schedules anything)
    let declared: HashMap<String, (StartPolicy, bool)> = listings
        .iter()
        .filter_map(|listing| {
            listing.declaration.as_ref().ok().map(|declaration| {
                (
                    listing.id.clone(),
                    (declaration.start, !declaration.schedule.is_empty()),
                )
            })
        })
        .collect();
    let db = host.project_schedule_db(project_id).await;
    // A listing that failed to parse keeps its rows: an invalid declaration
    // is not a removed one.
    let listed: Vec<String> = listings.iter().map(|listing| listing.id.clone()).collect();
    if let Err(error) = match &db {
        Ok(db) => schedule::retain_services(db, project_id, owner, &listed).await,
        Err(error) => Err(error.clone()),
    } {
        tracing::warn!(%error, project_id, "could not prune service schedules");
    }

    let mut ids: Vec<String> = supervisor
        .cells_for(project_id, owner)
        .iter()
        .map(|cell| cell.service.clone())
        .collect();
    for (id, (start, scheduled)) in &declared {
        let wanted = *start == StartPolicy::Launch || deploy == Some(id.as_str()) || *scheduled;
        if wanted && !ids.contains(id) {
            ids.push(id.clone());
        }
    }

    for id in ids {
        let cell = supervisor.cell(project_id, &key, owner, &id);
        let _ops = cell.ops.lock().await;
        let Some((start, _)) = declared.get(&id).copied() else {
            // Its rows went with `retain_services`; the task sees none and ends.
            schedule::wake_schedule((*host).clone(), &cell);
            let current = {
                let mut state = cell.state.lock().unwrap();
                state.status = ServiceState::Stopped;
                state.current.take()
            };
            if let Some(current) = current {
                host.log_boot(
                    &cell,
                    current.generation,
                    "declaration removed; stopping",
                    reason,
                )
                .await;
                retire(current).await;
                supervisor.host().release(project_id, owner, &id).await;
            }
            continue;
        };
        let package_source = source.clone();
        let package_id = id.clone();
        let package =
            match tokio::task::spawn_blocking(move || package_source.package(&package_id)).await {
                Ok(Ok(Some(package))) => package,
                Ok(Ok(None)) => continue,
                Ok(Err(error)) => {
                    host.log_boot(
                        &cell,
                        0,
                        &format!("could not read the package: {error}"),
                        reason,
                    )
                    .await;
                    continue;
                }
                Err(_) => continue,
            };
        match &db {
            Ok(db) => match schedule::sync(
                db,
                project_id,
                owner,
                &id,
                &package.declaration.schedule,
                chrono::Utc::now().timestamp(),
            )
            .await
            {
                Ok(_) => schedule::wake_schedule((*host).clone(), &cell),
                Err(error) => {
                    host.log_boot(&cell, 0, &error, reason).await;
                }
            },
            Err(error) => tracing::warn!(%error, project_id, "could not sync a service schedule"),
        }
        let (serving_hash, last_hash, sticky) = {
            let state = cell.state.lock().unwrap();
            (
                state
                    .current
                    .as_ref()
                    .filter(|current| current.serving())
                    .map(|current| current.source_hash.clone()),
                state.last_source_hash.clone(),
                state.sticky_stop,
            )
        };
        match serving_hash {
            Some(hash) if hash == package.source_hash => {}
            Some(_) => {
                let _ = replace(host, &cell, &package, reason).await;
            }
            None => {
                if last_hash.as_deref() != Some(package.source_hash.as_str()) {
                    let mut state = cell.state.lock().unwrap();
                    state.crashes.clear();
                    if matches!(
                        state.status,
                        ServiceState::Failed | ServiceState::UpdateFailed | ServiceState::Backoff
                    ) {
                        state.status = ServiceState::Stopped;
                    }
                    state.last_source_hash = Some(package.source_hash.clone());
                }
                let idle = cell.state.lock().unwrap().status == ServiceState::Stopped;
                let wanted = start == StartPolicy::Launch || deploy == Some(id.as_str());
                if wanted && !sticky && idle {
                    match boot(host, &cell, &package, reason).await {
                        Ok(incarnation) => install(host, &cell, incarnation),
                        // Not left `starting`: nothing is, and the next call or
                        // start reads the source again.
                        Err(error) => {
                            let mut state = cell.state.lock().unwrap();
                            if state.current.is_none() {
                                state.status = ServiceState::Stopped;
                            }
                            state.last_error = Some(error.message);
                        }
                    }
                }
            }
        }
    }
}

pub async fn deploy(
    host: &impl ApplySourceHost,
    target: &ServiceRef,
    actor: &str,
) -> Option<ServiceStatus> {
    let (task_host, task_target, actor) = (host.clone(), target.clone(), actor.to_string());
    let _ = detached(async move {
        apply(
            &task_host,
            task_host.service_supervisor(),
            &task_target.project_id,
            &task_target.owner,
            &actor,
            Some(&task_target.service),
        )
        .await;
        Ok(())
    })
    .await;
    target.status(host.service_supervisor())
}

#[async_trait]
pub trait ServiceStartupHost: ApplySourceHost {
    fn local_service_database(&self) -> &cairn_core_base::storage::LocalDb;
    async fn service_projects(&self) -> Vec<(String, String)>;
    async fn thread_service_owners(&self) -> Result<Vec<(String, ServiceOwner)>, String>;
    async fn project_service_source_ready(
        &self,
        project_id: &str,
        repo_path: &str,
    ) -> Result<bool, String>;
}

pub async fn start_at_boot(host: &impl ServiceStartupHost) {
    if let Err(error) = super::rows::finalize_orphaned_runs(host.local_service_database()).await {
        tracing::warn!(%error, "could not finalize orphaned service runs");
    }
    let projects = host.service_projects().await;
    schedule::resume_schedules(host, projects.into_iter().map(|(project_id, _)| project_id)).await;
    let owners = match host.thread_service_owners().await {
        Ok(owners) => owners,
        Err(error) => {
            tracing::warn!(%error, "could not list thread-owned services");
            return;
        }
    };
    let passes: Vec<_> = owners
        .into_iter()
        .map(|(project_id, owner)| {
            let host = host.clone();
            cairn_common::task::spawn(async move {
                apply_owner_at_boot(&host, &project_id, &owner).await
            })
        })
        .collect();
    for pass in passes {
        let _ = pass.await;
    }
}

async fn apply_owner_at_boot(
    host: &impl ServiceStartupHost,
    project_id: &str,
    owner: &ServiceOwner,
) {
    let thread = match owner {
        ServiceOwner::Thread { home, .. } => home.path(),
        ServiceOwner::Project | ServiceOwner::Pack { .. } => String::new(),
    };
    let thread = thread.as_str();
    tracing::info!(project_id, thread, "boot: applying a thread's services");
    let began = Instant::now();
    apply(
        host,
        host.service_supervisor(),
        project_id,
        owner,
        "runner start",
        None,
    )
    .await;
    tracing::info!(
        project_id,
        thread,
        duration_ms = began.elapsed().as_millis() as u64,
        "boot: applied a thread's services"
    );
}

pub async fn start_project_launch_services(host: &impl ServiceStartupHost) {
    if host
        .service_supervisor()
        .projects_current
        .swap(true, Ordering::AcqRel)
    {
        return;
    }
    for (project_id, repo_path) in host.service_projects().await {
        match host
            .project_service_source_ready(&project_id, &repo_path)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                tracing::debug!(
                    project_id,
                    repo_path,
                    "project repository is missing; its services do not start"
                );
                continue;
            }
            Err(error) => {
                tracing::warn!(%error, project_id, "could not resolve project service source at boot");
                continue;
            }
        }
        apply(
            host,
            host.service_supervisor(),
            &project_id,
            &ServiceOwner::Project,
            "runner start",
            None,
        )
        .await;
    }
    let deferred: Vec<Arc<Cell>> = host
        .service_supervisor()
        .cells
        .lock()
        .unwrap()
        .values()
        .filter(|cell| cell.owner == ServiceOwner::Project)
        .cloned()
        .collect();
    for cell in deferred {
        schedule::wake_schedule(host.clone(), &cell);
    }
}
