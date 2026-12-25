use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::sync::Mutex as TokioMutex;

use crate::orchestrator::base_advance::DefaultReconcileProject;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

pub(crate) const UPSTREAM_REMOTE: &str = cairn_core_base::jj::READ_ONLY_REMOTE;

const CHECK_TIMEOUT: Duration = Duration::from_secs(20);

const FETCH_TIMEOUT: Duration = Duration::from_secs(120);

const FETCH_BACKOFF_CAP: Duration = Duration::from_secs(30 * 60);

const COUNT_CAP: usize = 1000;

const COUNT_LIMIT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum UpstreamPhase {
    Check,
    Fetch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum UpstreamState {
    #[default]
    Pending,
    Current,
    Unreachable {
        phase: UpstreamPhase,
        message: String,
        since: DateTime<Utc>,
    },
    NoBranch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Count {
    pub count: usize,
    pub capped: bool,
}

#[derive(Debug, Clone)]
struct Counts {
    fork_tip: String,
    upstream_tip: String,
    ahead: Count,
    behind: Count,
}

#[derive(Debug, Default)]
struct Entry {
    imported_tip: Option<String>,
    checked_at: Option<DateTime<Utc>>,
    state: UpstreamState,
    fetch_failures: u32,
    next_fetch_at: Option<Instant>,
    counts: Option<Counts>,
    absence_settled: bool,
}

#[derive(Default)]
pub struct UpstreamSyncRegistry {
    entries: Mutex<HashMap<String, Entry>>,
    in_flight: Mutex<HashSet<String>>,
    rerun: Mutex<HashSet<String>>,
    generations: Mutex<HashMap<String, u64>>,
    // WHY: held for a check's store and state changes and for a switch change, never
    // across network I/O.
    gates: Mutex<HashMap<String, Arc<TokioMutex<()>>>>,
    settling: Mutex<HashSet<String>>,
    pub(crate) sync: crate::orchestrator::upstream_merge::SyncRegistry,
}

impl UpstreamSyncRegistry {
    fn with_entry<T>(&self, project_id: &str, f: impl FnOnce(&mut Entry) -> T) -> T {
        let mut entries = self.entries.lock().unwrap();
        f(entries.entry(project_id.to_string()).or_default())
    }

    fn forget(&self, project_id: &str) {
        self.entries.lock().unwrap().remove(project_id);
    }

    #[doc(hidden)]
    pub fn begin(&self, project_id: &str) -> bool {
        self.in_flight
            .lock()
            .unwrap()
            .insert(project_id.to_string())
    }

    fn end(&self, project_id: &str) {
        self.in_flight.lock().unwrap().remove(project_id);
    }

    #[doc(hidden)]
    pub fn begin_or_rerun(&self, project_id: &str) -> bool {
        let mut in_flight = self.in_flight.lock().unwrap();
        if in_flight.insert(project_id.to_string()) {
            return true;
        }
        self.rerun.lock().unwrap().insert(project_id.to_string());
        false
    }

    #[doc(hidden)]
    pub fn rerun_or_end(&self, project_id: &str) -> bool {
        let mut in_flight = self.in_flight.lock().unwrap();
        if self.rerun.lock().unwrap().remove(project_id) {
            return true;
        }
        in_flight.remove(project_id);
        false
    }

    pub(super) fn gate(&self, project_id: &str) -> Arc<TokioMutex<()>> {
        self.gates
            .lock()
            .unwrap()
            .entry(project_id.to_string())
            .or_default()
            .clone()
    }

    pub(super) fn observed_tip(&self, project_id: &str) -> Option<String> {
        self.entries
            .lock()
            .unwrap()
            .get(project_id)
            .filter(|entry| entry.state == UpstreamState::Current)
            .and_then(|entry| entry.imported_tip.clone())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn bump_generation_for_test(&self, project_id: &str) {
        self.bump_generation(project_id);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn generation_for_test(&self, project_id: &str) -> u64 {
        self.generation(project_id)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn fail_for_test(&self, project_id: &str) {
        self.fail(project_id, UpstreamPhase::Check, "no upstream remote");
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn observe_for_test(&self, project_id: &str, tip: &str) {
        self.with_entry(project_id, |entry| {
            entry.imported_tip = Some(tip.to_string());
            entry.state = UpstreamState::Current;
        });
    }

    pub(super) fn generation(&self, project_id: &str) -> u64 {
        self.generations
            .lock()
            .unwrap()
            .get(project_id)
            .copied()
            .unwrap_or_default()
    }

    fn bump_generation(&self, project_id: &str) {
        *self
            .generations
            .lock()
            .unwrap()
            .entry(project_id.to_string())
            .or_default() += 1;
    }

    fn fail(&self, project_id: &str, phase: UpstreamPhase, message: &str) {
        let message = first_line(message);
        self.with_entry(project_id, |entry| {
            let since = match &entry.state {
                UpstreamState::Unreachable {
                    phase: was,
                    message: said,
                    since,
                } if *was == phase && *said == message => {
                    log::debug!(
                        "upstream {phase:?} for project {project_id} still failing: {message}"
                    );
                    *since
                }
                _ => {
                    log::warn!("upstream {phase:?} for project {project_id} failed: {message}");
                    Utc::now()
                }
            };
            entry.state = UpstreamState::Unreachable {
                phase,
                message,
                since,
            };
        });
    }

    fn no_branch(&self, project_id: &str, at: DateTime<Utc>) {
        self.with_entry(project_id, |entry| {
            entry.checked_at = Some(at);
            entry.state = UpstreamState::NoBranch;
            entry.imported_tip = None;
            entry.counts = None;
            entry.absence_settled = true;
        });
    }
}

fn first_line(message: &str) -> String {
    message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("unknown error")
        .to_string()
}

#[doc(hidden)]
pub fn fetch_backoff(failures: u32) -> Duration {
    let minutes = 1u64 << failures.saturating_sub(1).min(16);
    Duration::from_secs(minutes * 60).min(FETCH_BACKOFF_CAP)
}

#[doc(hidden)]
pub fn followed(project: &DefaultReconcileProject) -> Option<(&str, &str)> {
    if !project.upstream_tracking {
        return None;
    }
    Some((
        project.upstream_full_name.as_deref()?,
        project.upstream_default_branch.as_deref()?,
    ))
}

pub(crate) fn spawn_check(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    project: &DefaultReconcileProject,
) -> bool {
    if followed(project).is_none() {
        return false;
    }
    spawn(orch, db, &project.id)
}

fn spawn(orch: &Orchestrator, db: &Arc<LocalDb>, project_id: &str) -> bool {
    if !orch.upstream_sync.begin(project_id) {
        return false;
    }
    run_claimed(orch, db, project_id);
    true
}

fn run_claimed(orch: &Orchestrator, db: &Arc<LocalDb>, project_id: &str) {
    let (orch, db, project_id) = (orch.clone(), db.clone(), project_id.to_string());
    cairn_common::task::spawn(async move {
        struct Checking(Arc<UpstreamSyncRegistry>, String, bool);
        impl Drop for Checking {
            fn drop(&mut self) {
                if !self.2 {
                    self.0.end(&self.1);
                }
            }
        }
        let mut checking = Checking(orch.upstream_sync.clone(), project_id.clone(), false);
        loop {
            check(&orch, &db, &project_id).await;
            crate::orchestrator::upstream_merge::spawn_attempt(&orch, &db, &project_id);
            if !orch.upstream_sync.rerun_or_end(&project_id) {
                checking.2 = true;
                break;
            }
        }
    });
}

pub(crate) fn spawn_settle(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    project: &DefaultReconcileProject,
) {
    if project.upstream_full_name.is_none() {
        return;
    }
    if !orch
        .upstream_sync
        .settling
        .lock()
        .unwrap()
        .insert(project.id.clone())
    {
        return;
    }
    let (orch, db, project_id) = (orch.clone(), db.clone(), project.id.clone());
    cairn_common::task::spawn(async move {
        if let Err(error) = settle(&orch, &db, &project_id).await {
            log::warn!("upstream bookmarks of project {project_id} not settled: {error}");
        }
        orch.upstream_sync
            .settling
            .lock()
            .unwrap()
            .remove(&project_id);
    });
}

#[doc(hidden)]
pub async fn settle(orch: &Orchestrator, db: &LocalDb, project_id: &str) -> Result<(), String> {
    let gate = orch.upstream_sync.gate(project_id);
    let _gate = gate.lock().await;
    let project = cairn_core_base::projects::crud::get_db(db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {project_id} not found"))?;
    if project.repo_path.is_empty() {
        return Ok(());
    }
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&project.repo_path));
    if !cairn_core_base::jj::is_jj_dir(&store) {
        return Ok(());
    }
    let keep = (project.upstream_tracking && project.upstream_full_name.is_some())
        .then_some(project.upstream_default_branch.as_deref())
        .flatten();
    let read = store.clone();
    let held = tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::remote_bookmark_names(&read, UPSTREAM_REMOTE)
    })
    .await
    .map_err(|error| format!("upstream settle read failed: {error}"))??;
    if held.iter().all(|name| keep == Some(name.as_str())) {
        return Ok(());
    }
    log::info!(
        "upstream of project {project_id}: forgetting stray store bookmarks {:?}",
        held.iter()
            .filter(|name| keep != Some(name.as_str()))
            .collect::<Vec<_>>()
    );
    forget_locked(orch, &store, Forget::AllBut(keep)).await
}

#[derive(PartialEq, Eq)]
struct Followed {
    repo: PathBuf,
    branch: String,
}

async fn load_followed(db: &LocalDb, project_id: &str) -> Option<Followed> {
    let project = cairn_core_base::projects::crud::get_db(db, project_id)
        .await
        .ok()
        .flatten()?;
    if !project.upstream_tracking
        || project.upstream_full_name.is_none()
        || project.repo_path.is_empty()
    {
        return None;
    }
    Some(Followed {
        repo: PathBuf::from(project.repo_path),
        branch: project.upstream_default_branch?,
    })
}

async fn still_followed(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    generation: u64,
    expected: &Followed,
) -> bool {
    orch.upstream_sync.generation(project_id) == generation
        && load_followed(db, project_id).await.as_ref() == Some(expected)
}

#[doc(hidden)]
pub async fn check(orch: &Orchestrator, db: &LocalDb, project_id: &str) {
    let registry = &orch.upstream_sync;
    let generation = registry.generation(project_id);
    let Some(mut followed) = load_followed(db, project_id).await else {
        return;
    };
    let git = orch.services.git.clone();
    let (probe_repo, asked) = (followed.repo.clone(), followed.branch.clone());
    let answer = tokio::task::spawn_blocking(move || {
        let has_remote = git
            .run(
                &probe_repo,
                vec![
                    "config".into(),
                    "--get".into(),
                    "remote.upstream.url".into(),
                ],
            )
            .ok()
            .is_some_and(|output| output.success && !output.stdout.trim().is_empty());
        if !has_remote {
            return Ok(None);
        }
        git.ls_remote_symref(&probe_repo, UPSTREAM_REMOTE, &asked, CHECK_TIMEOUT)
            .map(Some)
    })
    .await
    .map_err(|error| format!("upstream check task failed: {error}"))
    .and_then(|answer| answer);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &followed.repo);

    let fetch_needed = {
        let gate = registry.gate(project_id);
        let _gate = gate.lock().await;
        if !still_followed(orch, db, project_id, generation, &followed).await {
            return;
        }
        let heads = match answer {
            Ok(Some(heads)) => heads,
            Ok(None) => {
                registry.fail(project_id, UpstreamPhase::Check, "no upstream remote");
                crate::orchestrator::upstream_merge::upstream_gone(
                    orch,
                    db,
                    project_id,
                    "the checkout no longer has an `upstream` remote",
                )
                .await;
                return;
            }
            Err(error) => {
                registry.fail(project_id, UpstreamPhase::Check, &error);
                return;
            }
        };
        let mut tip = heads.branch_tip.clone();
        if let Some(renamed) = heads
            .head_branch
            .as_deref()
            .filter(|head| *head != followed.branch)
        {
            if let Err(error) = forget_locked(orch, &store, Forget::One(&followed.branch)).await {
                registry.fail(
                    project_id,
                    UpstreamPhase::Fetch,
                    &format!(
                        "could not drop `{}@upstream` to follow `{renamed}`: {error}",
                        followed.branch
                    ),
                );
                return;
            }
            if let Err(error) = cairn_core_base::projects::crud::set_upstream_default_branch_db(
                db,
                project_id,
                &followed.branch,
                renamed,
            )
            .await
            {
                registry.fail(project_id, UpstreamPhase::Check, &error.to_string());
                return;
            }
            log::info!(
                "upstream of project {project_id} changed its default branch from `{}` to \
                 `{renamed}`; following it",
                followed.branch
            );
            followed.branch = renamed.to_string();
            tip = heads.head_tip.clone();
            registry.with_entry(project_id, |entry| {
                entry.imported_tip = None;
                entry.counts = None;
                entry.fetch_failures = 0;
                entry.next_fetch_at = None;
                entry.absence_settled = false;
            });
        }
        let now = Utc::now();
        let Some(tip) = tip else {
            if !registry.with_entry(project_id, |entry| entry.absence_settled) {
                if let Err(error) = forget_locked(orch, &store, Forget::One(&followed.branch)).await
                {
                    registry.fail(project_id, UpstreamPhase::Fetch, &error);
                    return;
                }
            }
            registry.no_branch(project_id, now);
            crate::orchestrator::upstream_merge::upstream_gone(
                orch,
                db,
                project_id,
                "upstream no longer has the branch it was synced with",
            )
            .await;
            return;
        };
        let (held, backing_off) = registry.with_entry(project_id, |entry| {
            (
                entry.imported_tip.clone(),
                entry.next_fetch_at.is_some_and(|at| Instant::now() < at),
            )
        });
        if held.as_deref() == Some(tip.as_str()) {
            registry.with_entry(project_id, |entry| {
                entry.checked_at = Some(now);
                entry.state = UpstreamState::Current;
            });
            false
        } else if backing_off {
            return;
        } else {
            true
        }
    };

    if fetch_needed {
        let (fetch_store, fetched_branch) = (store.clone(), followed.branch.clone());
        let fetched =
            crate::orchestrator::base_branch_sync::with_fetch_lock(orch, &store, || async {
                {
                    let gate = registry.gate(project_id);
                    let _gate = gate.lock().await;
                    if !still_followed(orch, db, project_id, generation, &followed).await {
                        return None;
                    }
                }
                Some(
                    tokio::task::spawn_blocking(move || {
                        cairn_core_base::jj::fetch_remote_branch(
                            &fetch_store,
                            UPSTREAM_REMOTE,
                            &fetched_branch,
                            FETCH_TIMEOUT,
                        )
                    })
                    .await
                    .map_err(|error| format!("upstream fetch task failed: {error}"))
                    .and_then(|fetched| fetched),
                )
            })
            .await;
        let Some(fetched) = fetched else {
            return;
        };

        let gate = registry.gate(project_id);
        let _gate = gate.lock().await;
        if !still_followed(orch, db, project_id, generation, &followed).await {
            return;
        }
        let now = Utc::now();
        let imported = match fetched {
            Ok(Some(_)) => import_locked(orch, &store, &followed.branch).await,
            Ok(None) => {
                if let Err(error) = forget_locked(orch, &store, Forget::One(&followed.branch)).await
                {
                    registry.fail(project_id, UpstreamPhase::Fetch, &error);
                } else {
                    registry.no_branch(project_id, now);
                    crate::orchestrator::upstream_merge::upstream_gone(
                        orch,
                        db,
                        project_id,
                        "upstream no longer has the branch it was synced with",
                    )
                    .await;
                }
                return;
            }
            Err(error) => Err(error),
        }
        .and_then(|imported| {
            imported.ok_or_else(|| format!("`{}@upstream` did not import", followed.branch))
        });
        match imported {
            Ok(imported) => registry.with_entry(project_id, |entry| {
                if matches!(entry.state, UpstreamState::Unreachable { .. }) {
                    log::info!("upstream of project {project_id} is reachable again");
                }
                entry.imported_tip = Some(imported);
                entry.fetch_failures = 0;
                entry.next_fetch_at = None;
                entry.absence_settled = false;
                entry.checked_at = Some(now);
                entry.state = UpstreamState::Current;
            }),
            Err(error) => {
                registry.with_entry(project_id, |entry| {
                    entry.fetch_failures = entry.fetch_failures.saturating_add(1);
                    entry.next_fetch_at =
                        Some(Instant::now() + fetch_backoff(entry.fetch_failures));
                });
                registry.fail(project_id, UpstreamPhase::Fetch, &error);
                return;
            }
        }
    }

    let default_branch = crate::orchestrator::base_advance::load_project_default_branch(
        db,
        &orch.config_dir,
        project_id,
    )
    .await
    .ok()
    .flatten();
    if let Some(default_branch) = default_branch {
        refresh_counts(orch, project_id, &store, &default_branch).await;
    }
}

async fn import_locked(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    if !cairn_core_base::jj::is_jj_dir(store) {
        return Err(format!("no project store at {}", store.display()));
    }
    let _guard = orch
        .acquire_jj_store_lock(
            store,
            crate::orchestrator::StoreLockClass::Background,
            format!("import {branch}@upstream"),
        )
        .await;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (store, branch) = (store.to_path_buf(), branch.to_string());
    tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::import_remote_bookmark(&jj, &store, UPSTREAM_REMOTE, &branch)
    })
    .await
    .map_err(|error| format!("upstream import task failed: {error}"))?
}

#[derive(Clone, Copy)]
enum Forget<'a> {
    One(&'a str),
    AllBut(Option<&'a str>),
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub static FAIL_NEXT_FORGET: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

async fn forget_locked(orch: &Orchestrator, store: &Path, which: Forget<'_>) -> Result<(), String> {
    #[cfg(any(test, feature = "test-utils"))]
    if FAIL_NEXT_FORGET.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return Err("injected forget failure".to_string());
    }
    if !cairn_core_base::jj::is_jj_dir(store) {
        return Ok(());
    }
    let _guard = orch
        .acquire_jj_store_lock(
            store,
            crate::orchestrator::StoreLockClass::Background,
            "forget upstream bookmarks".to_string(),
        )
        .await;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = store.to_path_buf();
    let (one, keep, only) = match which {
        Forget::One(branch) => (true, None, Some(branch.to_string())),
        Forget::AllBut(keep) => (false, keep.map(str::to_string), None),
    };
    tokio::task::spawn_blocking(move || {
        if one {
            cairn_core_base::jj::forget_remote_bookmarks(
                &jj,
                &store,
                UPSTREAM_REMOTE,
                only.as_deref(),
            )
        } else {
            cairn_core_base::jj::forget_remote_bookmarks_except(
                &jj,
                &store,
                UPSTREAM_REMOTE,
                keep.as_deref(),
            )
        }
    })
    .await
    .map_err(|error| format!("upstream forget task failed: {error}"))?
}

async fn refresh_counts(orch: &Orchestrator, project_id: &str, store: &Path, default_branch: &str) {
    let registry = &orch.upstream_sync;
    let Some(upstream_tip) = registry.with_entry(project_id, |entry| entry.imported_tip.clone())
    else {
        return;
    };
    let fork_tip = match cairn_vcs::resolve_coordinate(store, default_branch).await {
        Ok(tip) => tip,
        Err(error) => {
            log::debug!("upstream count for project {project_id}: `{default_branch}` did not resolve: {error}");
            return;
        }
    };
    let fresh = registry.with_entry(project_id, |entry| {
        entry.counts.as_ref().is_some_and(|counts| {
            counts.fork_tip == fork_tip && counts.upstream_tip == upstream_tip
        })
    });
    if fresh {
        return;
    }
    match cairn_vcs::history::ancestry(store, &fork_tip, &upstream_tip, COUNT_CAP, COUNT_LIMIT)
        .await
    {
        Ok(ancestry) => registry.with_entry(project_id, |entry| {
            entry.counts = Some(Counts {
                fork_tip,
                upstream_tip,
                ahead: Count {
                    count: ancestry.behind.count,
                    capped: ancestry.behind.capped,
                },
                behind: Count {
                    count: ancestry.ahead.count,
                    capped: ancestry.ahead.capped,
                },
            });
        }),
        Err(error) => {
            log::debug!("upstream count for project {project_id} failed: {error}");
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamStatus {
    pub full_name: String,
    pub branch: String,
    pub tracking: bool,
    pub auto_sync: bool,
    pub sync: Option<crate::orchestrator::upstream_merge::SyncStatus>,
    pub sync_can_land: bool,
    pub state: UpstreamState,
    pub ahead: Option<usize>,
    pub behind: Option<usize>,
    pub capped: bool,
    pub upstream_tip: Option<String>,
    pub checked_at: Option<DateTime<Utc>>,
}

pub async fn status(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<Option<UpstreamStatus>, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let project = cairn_core_base::projects::crud::get_db(&db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {project_id} not found"))?;
    let (Some(full_name), Some(recorded)) =
        (project.upstream_full_name, project.upstream_default_branch)
    else {
        return Ok(None);
    };
    if project.upstream_tracking && !project.repo_path.is_empty() {
        let store =
            cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&project.repo_path));
        if let Some(default_branch) =
            crate::orchestrator::base_advance::load_project_default_branch(
                &db,
                &orch.config_dir,
                project_id,
            )
            .await
            .ok()
            .flatten()
        {
            refresh_counts(orch, project_id, &store, &default_branch).await;
        }
    }
    let auto_sync = project.upstream_tracking && project.upstream_auto_sync;
    let sync =
        crate::orchestrator::upstream_merge::sync_status(orch, &db, project_id, auto_sync).await;
    let sync_can_land = crate::orchestrator::upstream_merge::policy_lets_sync_land(
        &project.human_base_merge_policy,
    );
    let entries = orch.upstream_sync.entries.lock().unwrap();
    let empty = Entry::default();
    let entry = entries.get(project_id).unwrap_or(&empty);
    let counts = entry
        .counts
        .as_ref()
        .filter(|counts| Some(&counts.upstream_tip) == entry.imported_tip.as_ref());
    Ok(Some(UpstreamStatus {
        full_name,
        branch: recorded,
        tracking: project.upstream_tracking,
        auto_sync,
        sync,
        sync_can_land,
        state: if project.upstream_tracking {
            entry.state.clone()
        } else {
            UpstreamState::Pending
        },
        ahead: counts.map(|counts| counts.ahead.count),
        behind: counts.map(|counts| counts.behind.count),
        capped: counts.is_some_and(|counts| counts.ahead.capped || counts.behind.capped),
        upstream_tip: entry.imported_tip.clone(),
        checked_at: entry.checked_at,
    }))
}

pub async fn set_tracking(
    orch: &Orchestrator,
    project_id: &str,
    tracking: bool,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    {
        let gate = orch.upstream_sync.gate(project_id);
        let _gate = gate.lock().await;
        let project = cairn_core_base::projects::crud::get_db(&db, project_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("project {project_id} not found"))?;
        if project.upstream_full_name.is_none() {
            return Err(format!(
                "project {} records no upstream repository, so there is nothing to track",
                project.key
            ));
        }
        orch.upstream_sync.bump_generation(project_id);
        if !tracking {
            if !project.repo_path.is_empty() {
                let store = cairn_core_base::jj::project_store_dir(
                    &orch.config_dir,
                    Path::new(&project.repo_path),
                );
                forget_locked(orch, &store, Forget::AllBut(None)).await?;
            }
            orch.upstream_sync.forget(project_id);
        }
        cairn_core_base::projects::crud::set_upstream_tracking_db(&db, project_id, tracking)
            .await
            .map_err(|error| error.to_string())?;
        if !tracking {
            crate::orchestrator::upstream_merge::stand_down(
                orch,
                &db,
                project_id,
                "upstream tracking was turned off",
            )
            .await;
            return Ok(());
        }
    }
    if orch.upstream_sync.begin_or_rerun(project_id) {
        run_claimed(orch, &db, project_id);
    }
    Ok(())
}

pub async fn set_auto_sync(
    orch: &Orchestrator,
    project_id: &str,
    auto_sync: bool,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    {
        let gate = orch.upstream_sync.gate(project_id);
        let _gate = gate.lock().await;
        let project = cairn_core_base::projects::crud::get_db(&db, project_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("project {project_id} not found"))?;
        if project.upstream_full_name.is_none() {
            return Err(format!(
                "project {} records no upstream repository, so there is nothing to sync with",
                project.key
            ));
        }
        if auto_sync && !project.upstream_tracking {
            return Err(format!(
                "project {} does not track its upstream; turn upstream tracking on before \
                 syncing with it",
                project.key
            ));
        }
        orch.upstream_sync.bump_generation(project_id);
        cairn_core_base::projects::crud::set_upstream_auto_sync_db(&db, project_id, auto_sync)
            .await
            .map_err(|error| error.to_string())?;
        if !auto_sync {
            crate::orchestrator::upstream_merge::stand_down(
                orch,
                &db,
                project_id,
                "automatic sync with upstream was turned off",
            )
            .await;
            return Ok(());
        }
    }
    crate::orchestrator::upstream_merge::consent_given(orch, &db, project_id);
    Ok(())
}
