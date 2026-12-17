//! Following a fork's upstream (cairn/8586).
//!
//! A project whose repository is a fork records the repository it was forked
//! from (`projects.upstream_full_name`) and that repository's default branch.
//! While `projects.upstream_tracking` is on, every base-branch poll pass asks
//! upstream where its default branch is with one bounded `git ls-remote
//! --symref`. When the tip moved, the branch is fetched with plain git under the
//! repository's fetch lock, then imported under the store lock as the untracked
//! remote bookmark `<branch>@upstream`. How far the fork's default branch is
//! ahead of it and behind it is counted locally from the store.
//!
//! Upstream is read-only, by what Cairn does: only `ls-remote` and `fetch` run
//! against it, general store imports leave the remote out, the one import that
//! brings it in never tracks it, and publication refuses it. The operator's git
//! configuration and their checkout's `refs/remotes/upstream/*` are theirs:
//! nothing here writes the one or deletes the other.
//!
//! A project without an upstream, or with tracking off, issues no command
//! naming `upstream`. The state is in memory, like origin's: a restart resets it
//! to `Pending`.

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

/// The git remote a fork's upstream is reached through. S6 names it.
pub(crate) const UPSTREAM_REMOTE: &str = cairn_core_base::jj::READ_ONLY_REMOTE;

/// How long one `ls-remote` of upstream may take. Well inside the poll
/// interval, so a hung upstream is reported by the next tick.
const CHECK_TIMEOUT: Duration = Duration::from_secs(20);

/// How long one fetch of upstream may hold the repository's fetch lock, and so
/// the most an unhealthy upstream can delay origin's own fetch once per backoff
/// step.
const FETCH_TIMEOUT: Duration = Duration::from_secs(120);

/// Longest wait between fetch attempts after failures. Only fetches back off;
/// the `ls-remote` keeps running every pass so recovery is noticed.
const FETCH_BACKOFF_CAP: Duration = Duration::from_secs(30 * 60);

/// Ahead and behind are counted up to this many commits.
const COUNT_CAP: usize = 1000;

const COUNT_LIMIT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum UpstreamPhase {
    /// Asking upstream where its branch is.
    Check,
    /// Bringing upstream's branch into the store.
    Fetch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum UpstreamState {
    /// Not checked since launch.
    #[default]
    Pending,
    /// The store holds upstream's tip as of `checkedAt`.
    Current,
    /// Upstream could not be read or imported; `message` is the first line of
    /// why.
    Unreachable {
        phase: UpstreamPhase,
        message: String,
        since: DateTime<Utc>,
    },
    /// Upstream answered but has no such branch.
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
    /// Fork commits upstream lacks.
    ahead: Count,
    /// Upstream commits the fork lacks.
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
    /// This process has already made the store agree that upstream has no
    /// such branch. Not persisted: after a restart the first answer of absence
    /// forgets whatever bookmark an earlier run left.
    absence_settled: bool,
}

/// Per-process registry behind [`Orchestrator::upstream_sync`].
#[derive(Default)]
pub struct UpstreamSyncRegistry {
    entries: Mutex<HashMap<String, Entry>>,
    in_flight: Mutex<HashSet<String>>,
    /// Projects whose switch was turned on while a check was already running;
    /// that check runs once more when it ends.
    rerun: Mutex<HashSet<String>>,
    /// Bumped, under the project's gate, by every switch change. A check that
    /// began before the change finds a different value and stands down.
    generations: Mutex<HashMap<String, u64>>,
    /// One per project, held for a check's store and state changes and for a
    /// switch change, never across network I/O.
    gates: Mutex<HashMap<String, Arc<TokioMutex<()>>>>,
    /// Projects whose settle is running.
    settling: Mutex<HashSet<String>>,
    /// The automatic sync's state (`orchestrator::upstream_merge`).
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

    fn begin(&self, project_id: &str) -> bool {
        self.in_flight
            .lock()
            .unwrap()
            .insert(project_id.to_string())
    }

    fn end(&self, project_id: &str) {
        self.in_flight.lock().unwrap().remove(project_id);
    }

    /// Begin a check, or, when one is running, have it run once more. One
    /// step under the in-flight lock, so it cannot fall between a running
    /// check's last look at its rerun mark and its leaving.
    fn begin_or_rerun(&self, project_id: &str) -> bool {
        let mut in_flight = self.in_flight.lock().unwrap();
        if in_flight.insert(project_id.to_string()) {
            return true;
        }
        self.rerun.lock().unwrap().insert(project_id.to_string());
        false
    }

    /// A running check is done: claim a pending rerun (`true`, still in
    /// flight) or leave, in one step under the in-flight lock.
    fn rerun_or_end(&self, project_id: &str) -> bool {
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

    /// Upstream's tip as the last successful check imported it, while that
    /// check's answer stands: `None` before the first one, after a failure, and
    /// when upstream has no such branch. Only this tip may be synced, never a
    /// bookmark a failed or overtaken check left in the store.
    pub(super) fn observed_tip(&self, project_id: &str) -> Option<String> {
        self.entries
            .lock()
            .unwrap()
            .get(project_id)
            .filter(|entry| entry.state == UpstreamState::Current)
            .and_then(|entry| entry.imported_tip.clone())
    }

    /// Change the project's generation, as a switch change does.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn bump_generation_for_test(&self, project_id: &str) {
        self.bump_generation(project_id);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn generation_for_test(&self, project_id: &str) -> u64 {
        self.generation(project_id)
    }

    /// Record a failed check, as `check` does when upstream cannot be read.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn fail_for_test(&self, project_id: &str) {
        self.fail(project_id, UpstreamPhase::Check, "no upstream remote");
    }

    /// Record `tip` as a successful check's import, as `check` does.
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

    /// Record a failure, warning only when it is new: an upstream that fails
    /// the same way every minute should not flood the log.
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

fn fetch_backoff(failures: u32) -> Duration {
    let minutes = 1u64 << failures.saturating_sub(1).min(16);
    Duration::from_secs(minutes * 60).min(FETCH_BACKOFF_CAP)
}

/// The upstream a project follows, when it records one and tracking is on.
pub(crate) fn followed(project: &DefaultReconcileProject) -> Option<(&str, &str)> {
    if !project.upstream_tracking {
        return None;
    }
    Some((
        project.upstream_full_name.as_deref()?,
        project.upstream_default_branch.as_deref()?,
    ))
}

/// Start `project`'s upstream check in its own task, apart from origin's, so
/// a slow upstream never delays origin's check or anything after it. `false`
/// when the project follows no upstream or its previous check still runs.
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

/// Run checks for a project this caller has marked in flight, until no rerun
/// is pending.
fn run_claimed(orch: &Orchestrator, db: &Arc<LocalDb>, project_id: &str) {
    let (orch, db, project_id) = (orch.clone(), db.clone(), project_id.to_string());
    cairn_common::task::spawn(async move {
        /// Clears the in-flight mark if the check panics.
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
            // Every pass ends with the automatic sync's look at the pair it
            // left, which does nothing without the operator's consent.
            crate::orchestrator::upstream_merge::spawn_attempt(&orch, &db, &project_id);
            if !orch.upstream_sync.rerun_or_end(&project_id) {
                checking.2 = true;
                break;
            }
        }
    });
}

/// On every poll pass, for every project that records an upstream (tracking
/// on or off), hold its store to the rule that the only `@upstream` bookmark
/// is the branch the project follows, and none at all when tracking is off.
/// This is the enforcement: a stray left by a failed restore, a failed forget
/// after store creation, a shell import, or a store from before this rule is
/// gone within one pass. Store-side only: no command reaches upstream.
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

/// One settle. Cheap when there is nothing to do: one in-process read of the
/// store's view, no lock, no operation recorded.
async fn settle(orch: &Orchestrator, db: &LocalDb, project_id: &str) -> Result<(), String> {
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

/// What a check needs from the project's row, read fresh each time.
#[derive(PartialEq, Eq)]
struct Followed {
    repo: PathBuf,
    branch: String,
}

/// The project's upstream as the database records it now, or `None` when it
/// is not followed.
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

/// Whether a check that began at `generation` following `expected` may still
/// change anything. Called holding the project's gate.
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

/// One look at upstream: ask where its default branch is, fetch and import it
/// when the store does not hold that tip, and recount ahead/behind.
///
/// Network I/O (the `ls-remote` and the fetch) runs with no lock but the
/// repository's fetch lock. Everything that changes the store, the database or
/// the recorded state runs under the project's gate, and only after
/// re-reading that the project still follows the same branch and that no
/// switch change happened since the check began. A check overtaken by a
/// switch change therefore changes nothing, though a fetch already under way
/// may still finish writing the checkout's own tracking ref.
pub(crate) async fn check(orch: &Orchestrator, db: &LocalDb, project_id: &str) {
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

    // Judge the answer, under the gate.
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
            // The old bookmark goes first: were the column moved and this then
            // lost, nothing would ask about the old name again.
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
            // Forgotten by what the store holds, not by this process's memory,
            // which a restart empties while the bookmark stays.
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
        // The fetch holds only the repository's fetch lock.
        let (fetch_store, fetched_branch) = (store.clone(), followed.branch.clone());
        let fetched =
            crate::orchestrator::base_branch_sync::with_fetch_lock(orch, &store, || async {
                // Admitted only now that the fetch lock is held, under the
                // gate for this instant alone: a check that queued behind
                // another fetch while the switch went off never starts git.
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

        // Take what was fetched, under the gate.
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
                // Backs off from the first failure.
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

/// Import `<branch>@upstream` from its Git tracking ref, under the store lock.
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

/// Which `@upstream` bookmarks [`forget_locked`] makes absent.
#[derive(Clone, Copy)]
enum Forget<'a> {
    One(&'a str),
    AllBut(Option<&'a str>),
}

#[cfg(test)]
static FAIL_NEXT_FORGET: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Make `@upstream` bookmarks absent from the store, under the store lock. The
/// checkout's own `refs/remotes/upstream/*` are the operator's and are left
/// alone; general imports keep that remote out, so nothing brings the bookmark
/// back.
async fn forget_locked(orch: &Orchestrator, store: &Path, which: Forget<'_>) -> Result<(), String> {
    #[cfg(test)]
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

/// Recount ahead/behind when either tip moved since the last count.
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
            // `ancestry(from = fork, to = upstream)`: its `ahead` is upstream's
            // own commits, which is how far the fork is behind.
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

/// What the overview and the settings read show about a project's upstream.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamStatus {
    pub full_name: String,
    pub branch: String,
    pub tracking: bool,
    /// The operator's consent to syncing the default branch automatically.
    pub auto_sync: bool,
    /// The automatic sync's state; `None` while it is off.
    pub sync: Option<crate::orchestrator::upstream_merge::SyncStatus>,
    /// Whether the project's base-merge policy lets an automatic sync land:
    /// only `disabled` does, which the switch says before it is turned on.
    pub sync_can_land: bool,
    pub state: UpstreamState,
    pub ahead: Option<usize>,
    pub behind: Option<usize>,
    /// Either count stopped at the cap; the true value is at least it.
    pub capped: bool,
    pub upstream_tip: Option<String>,
    pub checked_at: Option<DateTime<Utc>>,
}

/// The project's upstream status, or `None` when it records no upstream.
/// Reads only the database, the in-memory registry and the local store, so it
/// never waits on upstream.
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

/// Turn following a project's upstream on or off. Off forgets everything this
/// process knew about it and every `<x>@upstream` bookmark in the store, and
/// leaves the operator's `upstream` remote and its tracking refs alone. On
/// checks at once rather than at the next tick. Refused for a project that
/// records no upstream.
///
/// Never waits on upstream: the gate it takes is held only for store and state
/// changes, and a check that began before this call stands down on its
/// changed generation.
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
            // Off is recorded only once the store holds no upstream bookmark,
            // so a failed cleanup leaves the switch on, to be turned off again.
            if !project.repo_path.is_empty() {
                let store = cairn_core_base::jj::project_store_dir(
                    &orch.config_dir,
                    Path::new(&project.repo_path),
                );
                forget_locked(orch, &store, Forget::AllBut(None)).await?;
            }
            orch.upstream_sync.forget(project_id);
        }
        // Off also withdraws the consent to sync automatically.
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
    // A check already running began before the switch turned on, so it runs
    // once more.
    if orch.upstream_sync.begin_or_rerun(project_id) {
        run_claimed(orch, &db, project_id);
    }
    Ok(())
}

/// Give or withdraw the operator's consent to syncing the project's default
/// branch with upstream automatically (`orchestrator::upstream_merge`).
/// Refused for a project that records no upstream, and turning it on is
/// refused while tracking is off: tracking is the read-only half, and syncing
/// only ever follows it. On attempts the current pair at once, even one this
/// process already tried. Off stops any attempt that has not begun landing
/// (its generation changed) and closes the blocked episode.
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

#[cfg(test)]
mod tests {
    use super::*;

    fn project(full_name: Option<&str>, tracking: bool) -> DefaultReconcileProject {
        DefaultReconcileProject {
            id: "p".into(),
            repo_path: "/tmp/p".into(),
            default_branch: "main".into(),
            upstream_full_name: full_name.map(str::to_string),
            upstream_default_branch: full_name.map(|_| "main".to_string()),
            upstream_tracking: tracking,
        }
    }

    #[test]
    fn only_a_recorded_and_tracked_upstream_is_followed() {
        assert_eq!(
            followed(&project(Some("up/repo"), true)),
            Some(("up/repo", "main"))
        );
        assert_eq!(followed(&project(Some("up/repo"), false)), None);
        assert_eq!(followed(&project(None, true)), None);
    }

    /// A recorded upstream is followed by default; the switch is refused where
    /// nothing is recorded, and turning it off is what the status reports.
    #[tokio::test]
    async fn tracking_defaults_on_toggles_and_is_refused_without_an_upstream() {
        let root = tempfile::tempdir().unwrap().keep();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(root.join("cairn.db"))
                .await
                .unwrap(),
        );
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('plain','default','Plain','plain','',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at,
                                  upstream_full_name,upstream_default_branch)
             VALUES('fork','default','Fork','fork','',1,1,'up/repo','main');",
        )
        .await
        .unwrap();
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        let tracking = |id: &'static str| {
            let db = db.clone();
            async move {
                cairn_core_base::projects::crud::get_db(&db, id)
                    .await
                    .unwrap()
                    .unwrap()
                    .upstream_tracking
            }
        };

        assert!(tracking("fork").await);
        let refused = set_tracking(&orch, "plain", true).await.unwrap_err();
        assert!(refused.contains("no upstream"), "{refused}");
        assert!(status(&orch, "plain").await.unwrap().is_none());

        set_tracking(&orch, "fork", false).await.unwrap();
        assert!(!tracking("fork").await);
        let off = status(&orch, "fork").await.unwrap().unwrap();
        assert_eq!((off.full_name.as_str(), off.tracking), ("up/repo", false));

        set_tracking(&orch, "fork", true).await.unwrap();
        assert!(tracking("fork").await);
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    /// Push one new commit to `remote`'s `branch` from a throwaway clone.
    fn advance(root: &Path, remote: &Path, branch: &str, name: &str) -> String {
        let clone = root.join(name);
        let remote = remote.to_string_lossy();
        git(root, &["clone", "-q", &remote, &clone.to_string_lossy()]);
        git(&clone, &["checkout", "-q", "-B", branch]);
        std::fs::write(clone.join(name), name).unwrap();
        git(&clone, &["add", "-A"]);
        git(
            &clone,
            &[
                "-c",
                "user.name=u",
                "-c",
                "user.email=u@e",
                "commit",
                "-qm",
                name,
            ],
        );
        git(
            &clone,
            &["push", "-q", "origin", &format!("HEAD:refs/heads/{branch}")],
        );
        git(&clone, &["rev-parse", "HEAD"])
    }

    fn remote_bookmarks(orch: &Orchestrator, store: &Path) -> String {
        cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir)
            .run(
                store,
                &[
                    "bookmark",
                    "list",
                    "--all-remotes",
                    "--ignore-working-copy",
                    "-T",
                    "name ++ \"@\" ++ remote ++ \" \" ++ tracked ++ \"\\n\"",
                ],
                "list remote bookmarks",
            )
            .unwrap()
    }

    fn orchestrator(db: Arc<LocalDb>, root: &Path, jj: &str) -> Orchestrator {
        orchestrator_at(db, root, &root.join("home"), jj)
    }

    fn orchestrator_at(db: Arc<LocalDb>, root: &Path, home: &Path, jj: &str) -> Orchestrator {
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
        );
        Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db, search)),
            Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new()
                    .with_git(cairn_core_base::services::RealGitClient)
                    .build(),
            ),
            home.to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .jj_binary_path(jj)
        .build()
    }

    /// An `upstream` URL that records each connection in `log` before serving.
    fn logged_url(upstream: &Path, log: &Path) -> String {
        let script = format!(
            "echo x >> {l}; exec git %s {u}",
            l = log.display(),
            u = upstream.display()
        );
        format!("ext::sh -c {}", script.replace(' ', "% "))
    }

    /// An `upstream` URL whose first connection is served at once and every
    /// later one waits for `gate` to exist; `started` appears with the first.
    fn gated_url(upstream: &Path, started: &Path, gate: &Path) -> String {
        let script = format!(
            "if [ -f {s} ]; then while [ ! -f {g} ]; do sleep 0.1; done; fi; touch {s}; \
             exec git %s {u}",
            s = started.display(),
            g = gate.display(),
            u = upstream.display()
        );
        format!("ext::sh -c {}", script.replace(' ', "% "))
    }

    /// The real poll against a real store, through every promise the switch
    /// makes: an upstream advance is imported untracked and counted in the same
    /// pass; Cairn writes nothing to the operator's git config; tracking turned
    /// off while a fetch is held open returns without waiting for it, and the
    /// overtaken check changes nothing; with tracking off, the operator's own
    /// fetch followed by a general import brings no upstream bookmark into the
    /// store, and with it on, a branch the poll never fetched stays out too; no
    /// cleanup deletes a checkout ref; absence after a restart and a renamed
    /// default branch are followed.
    #[tokio::test]
    async fn the_poll_follows_upstream_and_never_outlives_its_switch() {
        let Some(jj) = cairn_core_base::jj::tests::jj_bin() else {
            eprintln!("skipping: jj not resolvable");
            return;
        };
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let (repo, origin, upstream) = (
            root.join("fork"),
            root.join("origin.git"),
            root.join("upstream.git"),
        );
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        std::fs::write(repo.join("a"), "a").unwrap();
        git(&repo, &["add", "-A"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=u",
                "-c",
                "user.email=u@e",
                "commit",
                "-qm",
                "a",
            ],
        );
        for bare in [&origin, &upstream] {
            git(
                &root,
                &[
                    "clone",
                    "-q",
                    "--bare",
                    &repo.to_string_lossy(),
                    &bare.to_string_lossy(),
                ],
            );
        }
        let upstream_url = upstream.to_string_lossy().to_string();
        git(
            &repo,
            &["remote", "add", "origin", &origin.to_string_lossy()],
        );
        git(&repo, &["remote", "add", "upstream", &upstream_url]);
        git(&repo, &["config", "protocol.ext.allow", "always"]);
        git(&repo, &["fetch", "-q", "origin"]);
        let config_before = std::fs::read_to_string(repo.join(".git/config")).unwrap();

        let db = Arc::new(
            LocalDb::open_migrated_for_test(root.join("cairn.db"))
                .await
                .unwrap(),
        );
        db.execute(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,
                                  updated_at,upstream_full_name,upstream_default_branch)
             VALUES('fork','default','Fork','fork',?1,'main',1,1,'up/repo','main')",
            (repo.to_string_lossy().to_string(),),
        )
        .await
        .unwrap();
        let orch = orchestrator(db.clone(), &root, &jj);
        let env = cairn_core_base::jj::environment(&jj, &orch.config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&env, &orch.config_dir, &repo).unwrap();
        let origin_refs = git(&repo, &["for-each-ref", "refs/remotes/origin"]);
        let upstream_refs = || {
            git(
                &repo,
                &[
                    "for-each-ref",
                    "--format=%(refname)",
                    "refs/remotes/upstream",
                ],
            )
        };

        // An advance is imported untracked and counted in the same pass, and
        // the operator's git config is exactly as it was.
        let tip = advance(&root, &upstream, "main", "one");
        check(&orch, &db, "fork").await;
        let first = status(&orch, "fork").await.unwrap().unwrap();
        assert_eq!(first.state, UpstreamState::Current, "{first:?}");
        assert_eq!((first.ahead, first.behind), (Some(0), Some(1)));
        assert_eq!(first.upstream_tip.as_deref(), Some(tip.as_str()));
        assert!(remote_bookmarks(&orch, &store).contains("main@upstream false"));
        assert_eq!(
            git(&repo, &["for-each-ref", "refs/remotes/origin"]),
            origin_refs
        );
        assert_eq!(
            std::fs::read_to_string(repo.join(".git/config")).unwrap(),
            config_before
        );

        // Off while a fetch is held open: the switch does not wait for it,
        // and the overtaken check takes nothing once the fetch finishes.
        let (started, gate) = (root.join("started"), root.join("gate"));
        git(
            &repo,
            &[
                "remote",
                "set-url",
                "upstream",
                &gated_url(&upstream, &started, &gate),
            ],
        );
        advance(&root, &upstream, "main", "two");
        let overtaken = {
            let (orch, db) = (orch.clone(), db.clone());
            cairn_common::task::spawn(async move { check(&orch, &db, "fork").await })
        };
        for _ in 0..100 {
            if started.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!overtaken.is_finished(), "the fetch is held open");
        tokio::time::timeout(Duration::from_secs(10), set_tracking(&orch, "fork", false))
            .await
            .expect("turning tracking off does not wait on a fetch")
            .unwrap();
        assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
        std::fs::write(&gate, "").unwrap();
        overtaken.await.unwrap();
        assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
        assert!(
            upstream_refs().contains("refs/remotes/upstream/main"),
            "the checkout's ref is the operator's and stays"
        );

        // Off while a fetch waits for the repository's fetch lock: once the
        // lock frees, git never starts.
        cairn_core_base::projects::crud::set_upstream_tracking_db(&db, "fork", true)
            .await
            .unwrap();
        let log = root.join("connections");
        git(
            &repo,
            &[
                "remote",
                "set-url",
                "upstream",
                &logged_url(&upstream, &log),
            ],
        );
        let fetch_lock = crate::orchestrator::base_branch_sync::repository_lock(&orch, &repo);
        let held = fetch_lock.lock().await;
        let queued = {
            let (orch, db) = (orch.clone(), db.clone());
            cairn_common::task::spawn(async move { check(&orch, &db, "fork").await })
        };
        for _ in 0..100 {
            if log.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!queued.is_finished(), "the fetch waits for the lock");
        set_tracking(&orch, "fork", false).await.unwrap();
        drop(held);
        queued.await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&log).unwrap().lines().count(),
            1,
            "only the ls-remote reached upstream"
        );
        assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));

        // Off: the operator's own fetch and a general import bring nothing in.
        git(&repo, &["remote", "set-url", "upstream", &upstream_url]);
        advance(&root, &upstream, "feature", "feature");
        git(&repo, &["fetch", "-q", "upstream"]);
        cairn_core_base::jj::import_git(&env, &store).unwrap();
        assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
        assert!(upstream_refs().contains("refs/remotes/upstream/feature"));

        // On: the followed branch comes back untracked; a branch the poll
        // never fetched stays out of every general import.
        set_tracking(&orch, "fork", true).await.unwrap();
        check(&orch, &db, "fork").await;
        cairn_core_base::jj::import_git(&env, &store).unwrap();
        let on = remote_bookmarks(&orch, &store);
        assert!(on.contains("main@upstream false"), "{on}");
        assert!(!on.contains("feature@upstream"), "{on}");

        // Off whose cleanup fails is not recorded: the switch stays on and
        // the bookmark stays, until Off is asked again and succeeds.
        FAIL_NEXT_FORGET.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(set_tracking(&orch, "fork", false).await.is_err());
        assert!(
            cairn_core_base::projects::crud::get_db(&db, "fork")
                .await
                .unwrap()
                .unwrap()
                .upstream_tracking
        );
        assert!(remote_bookmarks(&orch, &store).contains("main@upstream"));
        set_tracking(&orch, "fork", false).await.unwrap();
        assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
        set_tracking(&orch, "fork", true).await.unwrap();
        check(&orch, &db, "fork").await;

        // A general import whose restore fails after `jj git import`
        // published leaves a stray; the next import completes the restore,
        // and in any case one settle pass removes it, every pass, not once.
        for next_import_first in [true, false] {
            // Clearing jj's record of the ref makes the next `jj git import`
            // bring `feature@upstream` in.
            cairn_core_base::jj::forget_remote_bookmarks(&env, &store, "upstream", Some("feature"))
                .unwrap();
            cairn_core_base::jj::FAIL_NEXT_RESTORE.with(|fail| fail.set(true));
            assert!(cairn_core_base::jj::import_git(&env, &store).is_err());
            assert!(remote_bookmarks(&orch, &store).contains("feature@upstream"));
            if next_import_first {
                cairn_core_base::jj::import_git(&env, &store).unwrap();
            }
            settle(&orch, &db, "fork").await.unwrap();
            let settled = remote_bookmarks(&orch, &store);
            assert!(!settled.contains("feature@upstream"), "{settled}");
            assert!(settled.contains("main@upstream false"), "{settled}");
        }

        // Tracking off and a stray present: one pass removes it, and nothing
        // reaches upstream.
        set_tracking(&orch, "fork", false).await.unwrap();
        cairn_core_base::jj::import_remote_bookmark(&env, &store, "upstream", "feature").unwrap();
        let quiet = root.join("quiet");
        git(
            &repo,
            &[
                "remote",
                "set-url",
                "upstream",
                &logged_url(&upstream, &quiet),
            ],
        );
        settle(&orch, &db, "fork").await.unwrap();
        assert!(!remote_bookmarks(&orch, &store).contains("@upstream"));
        assert!(!quiet.exists(), "settling never contacts upstream");
        git(&repo, &["remote", "set-url", "upstream", &upstream_url]);
        set_tracking(&orch, "fork", true).await.unwrap();
        check(&orch, &db, "fork").await;

        // A store created after the operator fetched upstream, whose forget
        // after `jj git init` failed, is repaired by one pass.
        let fresh_home = root.join("fresh-home");
        let fresh_env = cairn_core_base::jj::environment(&jj, &fresh_home);
        cairn_core_base::jj::FAIL_NEXT_INIT_FORGET.with(|fail| fail.set(true));
        assert!(
            cairn_core_base::jj::coordinate_repository(&fresh_env, &fresh_home, &repo).is_err()
        );
        let fresh_store = cairn_core_base::jj::project_store_dir(&fresh_home, &repo);
        let fresh = orchestrator_at(db.clone(), &root, &fresh_home, &jj);
        assert!(remote_bookmarks(&fresh, &fresh_store).contains("feature@upstream"));
        settle(&fresh, &db, "fork").await.unwrap();
        let repaired = remote_bookmarks(&fresh, &fresh_store);
        assert!(!repaired.contains("feature@upstream"), "{repaired}");

        // A restart forgets this process's state, not the store's bookmark;
        // the checkout's ref is still the operator's.
        let restarted = orchestrator(db.clone(), &root, &jj);
        git(&upstream, &["update-ref", "-d", "refs/heads/main"]);
        check(&restarted, &db, "fork").await;
        let gone = status(&restarted, "fork").await.unwrap().unwrap();
        assert_eq!(gone.state, UpstreamState::NoBranch, "{gone:?}");
        assert!(!remote_bookmarks(&restarted, &store).contains("main@upstream"));
        assert!(upstream_refs().contains("refs/remotes/upstream/main"));

        // Upstream's default branch is renamed: the column follows it.
        let trunk = advance(&root, &upstream, "trunk", "three");
        git(&upstream, &["symbolic-ref", "HEAD", "refs/heads/trunk"]);
        check(&restarted, &db, "fork").await;
        let renamed = status(&restarted, "fork").await.unwrap().unwrap();
        assert_eq!(renamed.branch, "trunk");
        assert_eq!(renamed.upstream_tip.as_deref(), Some(trunk.as_str()));
        let bookmarks = remote_bookmarks(&restarted, &store);
        assert!(bookmarks.contains("trunk@upstream false"), "{bookmarks}");
        assert!(!bookmarks.contains("main@upstream"), "{bookmarks}");
    }

    /// Turning tracking on while a check runs either starts a check or has the
    /// running one run again, never neither: the running check's last look at
    /// its rerun mark and its leaving are one step.
    #[test]
    fn turning_on_mid_check_always_gets_a_check() {
        let registry = UpstreamSyncRegistry::default();
        assert!(registry.begin("p"), "a poll's check is running");
        assert!(!registry.begin_or_rerun("p"), "on: the running one reruns");
        assert!(registry.rerun_or_end("p"), "it claims the rerun");
        assert!(!registry.rerun_or_end("p"), "and then leaves");
        assert!(
            registry.begin_or_rerun("p"),
            "a later switch starts its own"
        );
    }

    #[test]
    fn fetch_backoff_doubles_from_a_minute_to_half_an_hour() {
        let minutes: Vec<u64> = (1..=7).map(|n| fetch_backoff(n).as_secs() / 60).collect();
        assert_eq!(minutes, [1, 2, 4, 8, 16, 30, 30]);
    }
}
