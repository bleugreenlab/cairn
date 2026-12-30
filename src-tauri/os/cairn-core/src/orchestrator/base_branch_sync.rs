use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::FutureExt as _;
use tokio::sync::{Mutex as TokioMutex, Notify};

use crate::orchestrator::Orchestrator;

pub(crate) const BASE_BRANCH_POLL_INTERVAL: Duration = Duration::from_secs(60);

const POLL_CHECK_TIMEOUT: Duration = Duration::from_secs(45);

const MAX_PASSES_PER_SYNC: usize = 3;

const ERROR_EXCERPT_CHARS: usize = 120;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Startup,
    Push,
    Poll,
    Fetch,
    Publish,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Check,
    Sync,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncError {
    pub at: DateTime<Utc>,
    pub phase: Phase,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct Observation {
    order: u64,
    at: DateTime<Utc>,
}

fn older(slot: Option<u64>, observation: Observation) -> bool {
    slot.is_some_and(|order| observation.order < order)
}

fn claim(slot: &mut Option<u64>, observation: Observation) -> bool {
    if older(*slot, observation) {
        return false;
    }
    *slot = Some(observation.order);
    true
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BranchSync {
    pub checked_at: Option<DateTime<Utc>>,
    pub remote_tip: Option<String>,
    pub remote_tip_source: Option<Source>,
    pub sync_started_at: Option<DateTime<Utc>>,
    pub last_error: Option<SyncError>,
    pub no_origin: bool,
}

#[derive(Default)]
struct BranchEntry {
    state: BranchSync,
    in_flight: bool,
    tip_observed: Option<u64>,
    check_observed: Option<u64>,
}

impl BranchEntry {
    fn take_tip(&mut self, tip: Option<(String, Source)>, observation: Observation) -> bool {
        if !claim(&mut self.tip_observed, observation) {
            return false;
        }
        let (tip, source) = tip.unzip();
        self.state.remote_tip = tip;
        self.state.remote_tip_source = source;
        self.state.no_origin = false;
        true
    }

    fn take_check_success(&mut self, project_id: &str, branch: &str, observation: Observation) {
        if !claim(&mut self.check_observed, observation) {
            return;
        }
        self.state.checked_at = Some(observation.at);
        self.state.no_origin = false;
        if self
            .state
            .last_error
            .as_ref()
            .is_some_and(|error| error.phase == Phase::Check)
        {
            log::info!("origin check of `{branch}` for project {project_id} recovered");
            self.state.last_error = None;
        }
    }
}

fn set_error(
    state: &mut BranchSync,
    project_id: &str,
    branch: &str,
    phase: Phase,
    message: &str,
    at: DateTime<Utc>,
) {
    let repeat = state
        .last_error
        .as_ref()
        .is_some_and(|error| error.phase == phase && error.message == message);
    if repeat {
        log::debug!(
            "origin {phase:?} of `{branch}` for project {project_id} still failing: {message}"
        );
    } else {
        log::warn!("origin {phase:?} of `{branch}` for project {project_id} failed: {message}");
    }
    state.last_error = Some(SyncError {
        at,
        phase,
        message: message.to_string(),
    });
}

type BranchKey = (String, String);

fn key(project_id: &str, branch: &str) -> BranchKey {
    (project_id.to_string(), branch.to_string())
}

#[derive(Default)]
pub struct BaseBranchSyncRegistry {
    branches: Mutex<HashMap<BranchKey, BranchEntry>>,
    observations: AtomicU64,
    fetch_locks: Mutex<HashMap<PathBuf, Arc<TokioMutex<()>>>>,
    polls_in_flight: Mutex<HashSet<String>>,
    idle: Notify,
    pub(crate) unlanded: Arc<crate::orchestrator::unlanded_default::Sightings>,
    pub(crate) examined: crate::orchestrator::landing::repair::Examined,
}

impl BaseBranchSyncRegistry {
    pub fn snapshot(&self, project_id: &str, branch: &str) -> Option<BranchSync> {
        self.branches
            .lock()
            .unwrap()
            .get(&key(project_id, branch))
            .map(|entry| entry.state.clone())
    }

    #[doc(hidden)]
    pub fn observe(&self) -> Observation {
        self.observe_at(Utc::now())
    }

    #[doc(hidden)]
    pub fn observe_at(&self, at: DateTime<Utc>) -> Observation {
        Observation {
            order: self.observations.fetch_add(1, Ordering::SeqCst),
            at,
        }
    }

    fn with_entry<T>(
        &self,
        project_id: &str,
        branch: &str,
        f: impl FnOnce(&mut BranchEntry) -> T,
    ) -> T {
        let mut branches = self.branches.lock().unwrap();
        f(branches.entry(key(project_id, branch)).or_default())
    }

    fn with_state<T>(
        &self,
        project_id: &str,
        branch: &str,
        f: impl FnOnce(&mut BranchSync) -> T,
    ) -> T {
        self.with_entry(project_id, branch, |entry| f(&mut entry.state))
    }

    #[doc(hidden)]
    pub fn record_tip(
        &self,
        project_id: &str,
        branch: &str,
        tip: &str,
        source: Source,
        observation: Observation,
    ) -> bool {
        self.with_entry(project_id, branch, |entry| {
            entry.take_tip(Some((tip.to_string(), source)), observation)
        })
    }

    #[doc(hidden)]
    pub fn record_check(
        &self,
        project_id: &str,
        branch: &str,
        tip: Option<String>,
        source: Source,
        observation: Observation,
    ) -> bool {
        self.with_entry(project_id, branch, |entry| {
            entry.take_check_success(project_id, branch, observation);
            tip.is_some_and(|tip| entry.take_tip(Some((tip, source)), observation))
        })
    }

    #[doc(hidden)]
    pub fn record_absent(&self, project_id: &str, branch: &str, observation: Observation) {
        self.with_entry(project_id, branch, |entry| {
            entry.take_check_success(project_id, branch, observation);
            entry.take_tip(None, observation);
        });
    }

    #[doc(hidden)]
    pub fn record_no_origin(&self, project_id: &str, branch: &str, observation: Observation) {
        self.with_entry(project_id, branch, |entry| {
            if older(entry.tip_observed, observation) || older(entry.check_observed, observation) {
                return;
            }
            entry.tip_observed = Some(observation.order);
            entry.check_observed = Some(observation.order);
            entry.state = BranchSync {
                no_origin: true,
                ..BranchSync::default()
            };
        });
    }

    #[doc(hidden)]
    pub fn record_check_error(
        &self,
        project_id: &str,
        branch: &str,
        message: &str,
        observation: Observation,
    ) {
        self.with_entry(project_id, branch, |entry| {
            if claim(&mut entry.check_observed, observation) {
                set_error(
                    &mut entry.state,
                    project_id,
                    branch,
                    Phase::Check,
                    message,
                    observation.at,
                );
            }
        });
    }

    #[doc(hidden)]
    pub fn record_sync_error(
        &self,
        project_id: &str,
        branch: &str,
        message: &str,
        at: DateTime<Utc>,
    ) {
        self.with_state(project_id, branch, |state| {
            set_error(state, project_id, branch, Phase::Sync, message, at)
        });
    }

    fn record_sync_success(&self, project_id: &str, branch: &str) {
        self.with_state(project_id, branch, |state| {
            if state.last_error.take().is_some() {
                log::info!("sync of `{branch}` for project {project_id} recovered");
            }
        });
    }

    fn try_begin(&self, project_id: &str, branch: &str) -> bool {
        let mut branches = self.branches.lock().unwrap();
        let entry = branches.entry(key(project_id, branch)).or_default();
        if entry.in_flight {
            return false;
        }
        entry.in_flight = true;
        true
    }

    #[doc(hidden)]
    pub fn in_flight(&self, project_id: &str, branch: &str) -> bool {
        self.branches
            .lock()
            .unwrap()
            .get(&key(project_id, branch))
            .is_some_and(|entry| entry.in_flight)
    }

    fn mark_started(&self, project_id: &str, branch: &str, at: DateTime<Utc>) {
        self.with_state(project_id, branch, |state| state.sync_started_at = Some(at));
    }

    fn end(&self, project_id: &str, branch: &str) {
        {
            let mut branches = self.branches.lock().unwrap();
            if let Some(entry) = branches.get_mut(&key(project_id, branch)) {
                entry.in_flight = false;
                entry.state.sync_started_at = None;
            }
        }
        self.idle.notify_waiters();
    }

    async fn wait_idle(&self, project_id: &str, branch: &str) {
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.in_flight(project_id, branch) {
                return;
            }
            notified.await;
        }
    }

    fn begin_poll(&self, project_id: &str) -> bool {
        self.polls_in_flight
            .lock()
            .unwrap()
            .insert(project_id.to_string())
    }

    fn end_poll(&self, project_id: &str) {
        self.polls_in_flight.lock().unwrap().remove(project_id);
    }

    fn fetch_lock(&self, store: &Path) -> Arc<TokioMutex<()>> {
        self.fetch_locks
            .lock()
            .unwrap()
            .entry(store.to_path_buf())
            .or_insert_with(|| Arc::new(TokioMutex::new(())))
            .clone()
    }
}

struct InFlight<'a> {
    registry: &'a BaseBranchSyncRegistry,
    project_id: &'a str,
    branch: &'a str,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.registry.end(self.project_id, self.branch);
    }
}

#[doc(hidden)]
pub async fn drive<P, PF, B, BF>(
    registry: &BaseBranchSyncRegistry,
    project_id: &str,
    branch: &str,
    mut pass: P,
    mut still_behind: B,
) where
    P: FnMut() -> PF,
    PF: Future<Output = Result<(), String>>,
    B: FnMut() -> BF,
    BF: Future<Output = bool>,
{
    if !registry.try_begin(project_id, branch) {
        registry.wait_idle(project_id, branch).await;
        return;
    }
    let _in_flight = InFlight {
        registry,
        project_id,
        branch,
    };
    for _ in 0..MAX_PASSES_PER_SYNC {
        registry.mark_started(project_id, branch, Utc::now());
        let outcome = std::panic::AssertUnwindSafe(pass())
            .catch_unwind()
            .await
            .unwrap_or_else(|panic| Err(format!("the sync panicked: {}", panic_text(&*panic))));
        match outcome {
            Ok(()) => registry.record_sync_success(project_id, branch),
            Err(error) => {
                registry.record_sync_error(project_id, branch, &error, Utc::now());
                return;
            }
        }
        if !still_behind().await {
            return;
        }
    }
    log::warn!(
        "sync of `{branch}` for project {project_id} still behind origin after \
         {MAX_PASSES_PER_SYNC} passes; the next observation will retry"
    );
}

fn panic_text(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|said| (*said).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".to_string())
}

pub async fn sync(orch: &Orchestrator, project_id: &str, branch: &str) {
    let store = match project_repo_path(orch, project_id).await {
        Some(repo) => cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo),
        None => {
            log::debug!("base-branch sync: project {project_id} has no local repository");
            return;
        }
    };
    let is_default = project_default_branch(orch, project_id).await.as_deref() == Some(branch);
    drive(
        &orch.base_branch_sync,
        project_id,
        branch,
        || async move {
            if is_default {
                crate::orchestrator::base_advance::reconcile_default_advance(
                    orch, project_id, branch,
                )
                .await
            } else {
                crate::orchestrator::base_advance::reconcile_base_branch_advance(
                    orch, project_id, branch,
                )
                .await
            }
        },
        || store_lags_remote(orch, project_id, &store, branch),
    )
    .await;
}

pub(crate) async fn observe_remote_tip(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    tip: &str,
    source: Source,
    observation: Observation,
) {
    if orch
        .base_branch_sync
        .record_tip(project_id, branch, tip, source, observation)
    {
        sync_if_behind(orch, project_id, branch, tip, source).await;
    }
}

async fn sync_if_behind(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    tip: &str,
    source: Source,
) {
    let Some(repo) = project_repo_path(orch, project_id).await else {
        return;
    };
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    if !store_lags_remote(orch, project_id, &store, branch).await {
        return;
    }
    log::info!(
        "origin `{branch}` for project {project_id} is at {} ({source:?}); syncing the store",
        short(tip)
    );
    let orch = orch.clone();
    let project_id = project_id.to_string();
    let branch = branch.to_string();
    {
        let (orch, project_id, branch) = (orch.clone(), project_id.clone(), branch.clone());
        cairn_common::task::spawn(async move {
            orch.pr()
                .observe_external_resolutions(&orch, &project_id, &branch)
                .await
        });
    }
    cairn_common::task::spawn(async move { sync(&orch, &project_id, &branch).await });
}

async fn store_lags_remote(
    orch: &Orchestrator,
    project_id: &str,
    store: &Path,
    branch: &str,
) -> bool {
    let Some(tip) = orch
        .base_branch_sync
        .snapshot(project_id, branch)
        .and_then(|state| state.remote_tip)
    else {
        return false;
    };
    let coordinate = cairn_core_base::jj::store_base_revision(store, branch);
    let Ok(served) = cairn_vcs::resolve_coordinate(store, &coordinate).await else {
        return true;
    };
    store_lacks_origin(orch, store, branch, &served, &tip).await
}

async fn store_lacks_origin(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
    local: &str,
    remote: &str,
) -> bool {
    let contains = cairn_vcs::commit_stamp(store, local, Some(remote))
        .await
        .ok()
        .and_then(|stamp| stamp.contains);
    if contains == Some(true) {
        return false;
    }
    let accepted =
        match crate::orchestrator::base_advance::managed_publication_claims(orch, store, branch)
            .await
        {
            Ok(Some(accepted)) => accepted,
            Ok(None) => return true,
            Err(error) => {
                log::warn!(
                    "could not establish managed publication authority for `{branch}`: {error}"
                );
                return true;
            }
        };
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let budget = orch.automatic_compute_budget;
    let (store, branch, local, remote) = (
        store.to_path_buf(),
        branch.to_string(),
        local.to_string(),
        remote.to_string(),
    );
    let superseded = tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::origin_copy_is_superseded_with_accepted(
            &jj, &store, &branch, &local, &remote, &accepted, budget,
        )
        .map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| error.to_string())
    .and_then(|answer| answer);
    match superseded {
        Ok(superseded) => !superseded,
        Err(error) => {
            log::debug!("could not tell whether origin's copy is the store's own: {error}");
            true
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginDrift {
    pub branch: String,
    pub local: Option<String>,
    pub remote: String,
    pub state: BranchSync,
}

impl OriginDrift {
    pub fn describe(&self, now: DateTime<Utc>) -> String {
        let local = self
            .local
            .as_deref()
            .map(|local| format!("`{}`", short(local)))
            .unwrap_or_else(|| "nothing that resolves".to_string());
        format!(
            "the store's `{branch}` is at {local}, but origin's is at `{remote}`, which it does not \
             contain ({why})",
            branch = self.branch,
            remote = short(&self.remote),
            why = stale_reason(&self.state, now),
        )
    }
}

pub async fn known_drift(
    orch: &Orchestrator,
    project_id: &str,
    store: &Path,
    branch: &str,
) -> Option<OriginDrift> {
    let state = orch.base_branch_sync.snapshot(project_id, branch)?;
    let remote = state.remote_tip.clone()?;
    let coordinate = cairn_core_base::jj::store_base_revision(store, branch);
    let local = cairn_vcs::resolve_coordinate(store, &coordinate).await.ok();
    let lacks = match local.as_deref() {
        Some(local) => store_lacks_origin(orch, store, branch, local, &remote).await,
        None => true,
    };
    lacks.then(|| OriginDrift {
        branch: branch.to_string(),
        local,
        remote,
        state,
    })
}

pub(crate) async fn refuse_if_behind_origin(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
) -> Result<(), String> {
    for project_id in projects_for_store(orch, store).await {
        if known_drift(orch, &project_id, store, branch)
            .await
            .is_none()
        {
            continue;
        }
        sync_boxed(orch.clone(), project_id.clone(), branch.to_string()).await;
        if let Some(drift) = known_drift(orch, &project_id, store, branch).await {
            return Err(format!(
                "Refusing to publish `{branch}`: {}. Publishing it would push a commit that does \
                 not descend from origin's tip. The store takes origin's copy itself when it is a \
                 fast-forward; `cairn:~/rebase` on the branch's node says where that stands.",
                drift.describe(Utc::now())
            ));
        }
    }
    Ok(())
}

pub(crate) async fn record_publication(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
    tip: &str,
    observation: Observation,
) {
    for project_id in projects_for_store(orch, store).await {
        if orch
            .base_branch_sync
            .snapshot(&project_id, branch)
            .is_some()
        {
            orch.base_branch_sync.record_check(
                &project_id,
                branch,
                Some(tip.to_string()),
                Source::Publish,
                observation,
            );
        }
    }
}

const MINT_CHECK_TIMEOUT: Duration = Duration::from_secs(15);
const MINT_SYNC_TIMEOUT: Duration = Duration::from_secs(60);

// WHY: Runs on the orchestrator's own runtime, never a throwaway one, so the replay the sync starts
// for the base's other children is not cancelled when this returns.
#[doc(hidden)]
pub fn bring_base_current_for_mint(
    orch: &Orchestrator,
    project_id: &str,
    base_branch: &str,
) -> Option<String> {
    if cairn_common::upstream_base::UpstreamBase::parse(base_branch).is_some() {
        return None;
    }
    let (answer, answered) = std::sync::mpsc::channel();
    let task = {
        let orch = orch.clone();
        let project_id = project_id.to_string();
        let base_branch = base_branch.to_string();
        async move {
            let _ = answer.send(bring_base_current(&orch, &project_id, &base_branch).await);
        }
    };
    orch.spawn_detached(task);
    match answered.recv_timeout(MINT_CHECK_TIMEOUT + MINT_SYNC_TIMEOUT + Duration::from_secs(5)) {
        Ok(note) => note,
        Err(_) => {
            log::warn!(
                "job preparation: could not settle origin's `{base_branch}` for project \
                 {project_id} in time; cutting from the store's copy"
            );
            None
        }
    }
}

async fn bring_base_current(
    orch: &Orchestrator,
    project_id: &str,
    base_branch: &str,
) -> Option<String> {
    if project_default_branch(orch, project_id).await.as_deref() == Some(base_branch) {
        return None;
    }
    let repo = project_repo_path(orch, project_id).await?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    poll_project_within(
        orch,
        project_id,
        &repo,
        &[base_branch.to_string()],
        MINT_CHECK_TIMEOUT,
    )
    .await;
    if store_lags_remote(orch, project_id, &store, base_branch).await {
        let _ = tokio::time::timeout(MINT_SYNC_TIMEOUT, sync(orch, project_id, base_branch)).await;
    }
    let drift = known_drift(orch, project_id, &store, base_branch).await?;
    Some(format!(
        "## Your starting point is behind origin\n\nThis branch was cut from `{base_branch}` as \
         the store holds it, but {}. Cairn could not take origin's copy before starting you. \
         Once the store takes it, your branch is replayed onto it automatically; until then \
         `cairn:~/rebase` says where that stands, and anything you read of `{base_branch}` is the \
         store's older copy.",
        drift.describe(Utc::now())
    ))
}

// WHY: Publication re-checks through sync, sync replays the branch's children, and a replay
// publishes; the compiler cannot compute an async fn's future type through that cycle, so a plain
// fn ends it.
fn sync_boxed(
    orch: Orchestrator,
    project_id: String,
    branch: String,
) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move { sync(&orch, &project_id, &branch).await })
}

pub async fn fast_forward_now(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<String, String> {
    let repo = project_repo_path(orch, project_id)
        .await
        .ok_or_else(|| "Cairn holds no repository path for this project".to_string())?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    let coordinate = cairn_core_base::jj::store_base_revision(&store, branch);
    let before = cairn_vcs::resolve_coordinate(&store, &coordinate)
        .await
        .ok();
    let versions = {
        let (store, branch) = (store.clone(), branch.to_string());
        tokio::task::spawn_blocking(move || cairn_vcs::local_bookmark_targets(&store, &branch))
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default()
    };
    sync(orch, project_id, branch).await;
    let coordinate = cairn_core_base::jj::store_base_revision(&store, branch);
    let after = cairn_vcs::resolve_coordinate(&store, &coordinate)
        .await
        .ok();
    let state = orch
        .base_branch_sync
        .snapshot(project_id, branch)
        .unwrap_or_default();
    if let Some(error) = state.last_error {
        return fast_forward_sync_failure(branch, &error);
    }
    let named = |commit: &Option<String>| {
        commit
            .as_deref()
            .map(|commit| format!("`{}`", short(commit)))
            .unwrap_or_else(|| "nothing".to_string())
    };
    Ok(match (&before, &after, state.remote_tip.as_deref()) {
        (None, Some(after), _) if versions.len() > 1 => format!(
            "Settled `{branch}`'s conflicted name onto origin's `{}`, which contains every version \
             the store recorded ({}), so nothing was dropped. Work cut from it is being replayed \
             onto the new tip.",
            short(after),
            versions
                .iter()
                .map(|version| format!("`{}`", short(version)))
                .collect::<Vec<_>>()
                .join(" and ")
        ),
        (before, after, _) if before != after => format!(
            "Fast-forwarded `{branch}` from {} to origin's {}. Work cut from it is being \
             replayed onto the new tip.",
            named(before),
            named(after)
        ),
        (_, _, None) => format!("Origin holds no `{branch}`, so there is nothing to take."),
        (_, _, Some(tip)) => format!(
            "`{branch}` already contains origin's `{}`; there is nothing to take.",
            short(tip)
        ),
    })
}

#[doc(hidden)]
pub fn fast_forward_sync_failure(branch: &str, error: &SyncError) -> Result<String, String> {
    let message = &error.message;
    if is_origin_take_refusal(error) {
        Ok(format!("Fast-forward refused: {message}"))
    } else {
        Err(format!(
            "`{branch}` was not fast-forwarded from origin: {message}"
        ))
    }
}

fn is_origin_take_refusal(error: &SyncError) -> bool {
    error.phase == Phase::Sync
        && error
            .message
            .starts_with(cairn_core_base::jj::ORIGIN_SCAFFOLDING_REFUSAL)
}

async fn projects_for_store(orch: &Orchestrator, store: &Path) -> Vec<String> {
    match crate::orchestrator::base_advance::load_projects_for_default_reconcile(orch).await {
        Ok(projects) => projects
            .into_iter()
            .filter(|(_, project)| {
                cairn_core_base::jj::project_store_dir(
                    &orch.config_dir,
                    Path::new(&project.repo_path),
                ) == store
            })
            .map(|(_, project)| project.id)
            .collect(),
        Err(error) => {
            log::warn!("could not list projects to judge origin drift: {error}");
            Vec::new()
        }
    }
}

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct FetchRecord<'a> {
    pub project_id: &'a str,
    pub source: Source,
}

// WHY: Never acquire the jj store lock while holding this one: the merge fold takes them in the
// opposite order.
#[doc(hidden)]
pub async fn with_fetch_lock<T, F>(
    orch: &Orchestrator,
    store: &Path,
    fetch: impl FnOnce() -> F,
) -> T
where
    F: Future<Output = T>,
{
    let lock = orch.base_branch_sync.fetch_lock(store);
    let _guard = lock.lock().await;
    fetch().await
}

// WHY: git worktree add writes an all-zero placeholder HEAD before the real commit, and a fetch's
// connectivity check that walks worktree HEADs in that window fails with `bad object`, so adding or
// removing a worktree holds this lock too.
#[doc(hidden)]
pub fn repository_lock(orch: &Orchestrator, repo_path: &Path) -> Arc<TokioMutex<()>> {
    orch.base_branch_sync
        .fetch_lock(&cairn_core_base::jj::project_store_dir(
            &orch.config_dir,
            repo_path,
        ))
}

async fn observe_origin(
    orch: &Orchestrator,
    store: &Path,
    branch: &str,
) -> (Observation, Result<Option<String>, String>) {
    let registry = &orch.base_branch_sync;
    let (fetch_store, fetched_branch) = (store.to_path_buf(), branch.to_string());
    with_fetch_lock(orch, store, || async {
        let observation = registry.observe();
        let fetched = tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::fetch_origin_observation(&fetch_store, &fetched_branch)
        })
        .await
        .map_err(|error| format!("git fetch origin task failed: {error}"))
        .and_then(|fetched| fetched);
        (observation, fetched)
    })
    .await
}

// WHY: a landing is pinned before its merge is sent, so pins read after a fetch cover every merge
// the fetched tip can hold. The caller exposes the tip only once this succeeds.
async fn settle_fetched_landings(
    orch: &Orchestrator,
    store: &Path,
    repo_path: &Path,
    branch: &str,
    tip: &str,
) -> Result<(), String> {
    use crate::orchestrator::landing::pull_request::{has_landing_pins, link_pending_landings};
    if !has_landing_pins(orch, repo_path)? {
        return Ok(());
    }
    for project_id in projects_for_store(orch, store).await {
        link_pending_landings(orch, &project_id, repo_path, branch, tip).await?;
    }
    Ok(())
}

// WHY: another sync, or a fetch Cairn does not run, can move the ref after `before` was read. An
// older tip is advanced; anything else is at least as new as this one and stands.
fn publish_checked_tip(
    repo: &Path,
    tracking: &str,
    tip: &str,
    before: Option<String>,
) -> Result<String, String> {
    let mut expected = before;
    loop {
        let output = crate::env::git()
            .args([
                "update-ref",
                tracking,
                tip,
                expected.as_deref().unwrap_or_default(),
            ])
            .current_dir(repo)
            .output()
            .map_err(|error| format!("publish {tracking}: {error}"))?;
        if output.status.success() {
            return Ok(tip.to_string());
        }
        let standing = read_ref(repo, tracking);
        if standing == expected {
            return Err(format!(
                "publish {tracking}: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        match standing {
            Some(standing)
                if standing == tip
                    || !crate::runs::publication::git_is_ancestor(repo, &standing, tip) =>
            {
                return Ok(standing)
            }
            moved => expected = moved,
        }
    }
}

async fn expose_fetched_tip(
    orch: &Orchestrator,
    store: &Path,
    repo_path: &Path,
    branch: &str,
    tip: &str,
    before: Option<String>,
) -> Result<String, String> {
    settle_fetched_landings(orch, store, repo_path, branch, tip).await?;
    let (repo, checked) = (repo_path.to_path_buf(), tip.to_string());
    let tracking = format!("refs/remotes/origin/{branch}");
    let standing = with_fetch_lock(orch, store, || async {
        tokio::task::spawn_blocking(move || publish_checked_tip(&repo, &tracking, &checked, before))
            .await
            .map_err(|error| format!("publishing origin's `{branch}` did not finish: {error}"))?
    })
    .await?;
    if standing != tip {
        settle_fetched_landings(orch, store, repo_path, branch, &standing).await?;
    }
    Ok(standing)
}

// WHY: Scoped to one branch: a whole-remote fetch rewrote agent branches' tracking refs from a
// lagging advertisement and walked them backwards. Every store import reads the tracking ref, so
// the fetch lands in a private ref and only a checked tip reaches the shared one.
#[doc(hidden)]
pub async fn fetch_origin_serialized(
    orch: &Orchestrator,
    repo_path: &Path,
    branch: &str,
    record: Option<FetchRecord<'_>>,
) -> Result<(), String> {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let git = orch.services.git.clone();
    let registry = &orch.base_branch_sync;
    let (repo, fetched_branch) = (repo_path.to_path_buf(), branch.to_string());
    let (observation, fetched) = with_fetch_lock(orch, &store, || async {
        let observation = registry.observe();
        let fetched = tokio::task::spawn_blocking(move || {
            let before = read_ref(&repo, &format!("refs/remotes/origin/{fetched_branch}"));
            git.fetch_origin_branch(&repo, &fetched_branch)
                .map(|tip| (before, tip))
        })
        .await
        .map_err(|error| format!("git fetch origin task failed: {error}"))
        .and_then(|fetched| fetched);
        (observation, fetched)
    })
    .await;
    let result = match fetched {
        Ok((before, tip)) => {
            expose_fetched_tip(orch, &store, repo_path, branch, &tip, before.clone())
                .await
                .map(|standing| (before, standing))
        }
        Err(error) => Err(error),
    };
    if let Some(record) = record {
        match &result {
            Ok((old, tip)) => {
                let accepted = registry.record_check(
                    record.project_id,
                    branch,
                    Some(tip.clone()),
                    record.source,
                    observation,
                );
                if let (true, Some(old)) = (accepted, old.as_deref()) {
                    crate::projects::segment_warmer::start(
                        orch,
                        record.project_id,
                        repo_path,
                        Some(old),
                        tip,
                    );
                }
            }
            Err(error) => {
                registry.record_check_error(record.project_id, branch, error, observation)
            }
        }
    }
    result.map(drop)
}

pub(crate) async fn fetch_origin_observation_serialized(
    orch: &Orchestrator,
    repo_path: &Path,
    branch: &str,
    record: FetchRecord<'_>,
) -> Result<Option<String>, String> {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let registry = &orch.base_branch_sync;
    let (observation, mut result) = observe_origin(orch, &store, branch).await;
    if let Ok(Some(tip)) = &result {
        let settled = settle_fetched_landings(orch, &store, repo_path, branch, tip).await;
        if let Err(error) = settled {
            result = Err(error);
        }
    }
    match &result {
        Ok(Some(tip)) => {
            registry.record_check(
                record.project_id,
                branch,
                Some(tip.clone()),
                record.source,
                observation,
            );
        }
        Ok(None) => registry.record_absent(record.project_id, branch, observation),
        Err(error) => registry.record_check_error(record.project_id, branch, error, observation),
    }
    result
}

#[doc(hidden)]
pub fn read_ref(repo: &Path, refname: &str) -> Option<String> {
    let output = crate::env::git()
        .args(["rev-parse", "--verify", "--quiet", refname])
        .current_dir(repo)
        .output()
        .ok()?;
    let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
    (output.status.success() && !value.is_empty()).then_some(value)
}

pub(crate) fn spawn_base_branch_poll(orch: &Orchestrator) {
    crate::orchestrator::unlanded_default::register(orch);
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut ticks = tokio::time::interval(BASE_BRANCH_POLL_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            let pass = orch.clone();
            let joined = crate::orchestrator::base_advance::supervised_sweep_pass(async move {
                poll_once(&pass).await;
            })
            .await;
            if let Err(error) = joined {
                log::error!("base-branch poll pass ended abnormally; retrying next cycle: {error}");
            }
        }
    });
}

pub(crate) async fn poll_once(orch: &Orchestrator) {
    let projects =
        match crate::orchestrator::base_advance::load_projects_for_default_reconcile(orch).await {
            Ok(projects) => projects,
            Err(error) => {
                log::warn!("base-branch poll: failed to load projects: {error}");
                return;
            }
        };
    for (db, project) in projects {
        crate::orchestrator::upstream_sync::spawn_settle(orch, &db, &project);
        crate::orchestrator::upstream_sync::spawn_check(orch, &db, &project);
        if !orch.base_branch_sync.begin_poll(&project.id) {
            continue;
        }
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            let _polling = Polling {
                registry: orch.base_branch_sync.clone(),
                project_id: project.id.clone(),
            };
            let mut branches = vec![project.default_branch.clone()];
            match crate::orchestrator::base_advance::load_tracked_base_branches(
                &db,
                &project.id,
                &project.default_branch,
            )
            .await
            {
                Ok(tracked) => branches.extend(tracked),
                Err(error) => log::warn!(
                    "base-branch poll: could not list project {}'s base branches; checking only \
                     `{}`: {error}",
                    project.id,
                    project.default_branch
                ),
            }
            poll_project(&orch, &project.id, Path::new(&project.repo_path), &branches).await;
            crate::orchestrator::unlanded_default::check(
                &orch,
                &db,
                &project.id,
                Path::new(&project.repo_path),
                &project.default_branch,
            )
            .await;
            crate::orchestrator::landing::repair::check(
                &orch,
                &db,
                &project.id,
                Path::new(&project.repo_path),
                &project.default_branch,
            )
            .await;
        });
    }
}

struct Polling {
    registry: Arc<BaseBranchSyncRegistry>,
    project_id: String,
}

impl Drop for Polling {
    fn drop(&mut self) {
        self.registry.end_poll(&self.project_id);
    }
}

#[doc(hidden)]
pub async fn poll_project(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &Path,
    branches: &[String],
) {
    poll_project_within(orch, project_id, repo_path, branches, POLL_CHECK_TIMEOUT).await
}

#[doc(hidden)]
pub async fn poll_project_within(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &Path,
    branches: &[String],
    timeout: Duration,
) {
    let git = orch.services.git.clone();
    let repo = repo_path.to_path_buf();
    let asked = branches.to_vec();
    let registry = &orch.base_branch_sync;
    // WHY: Stamped before origin is asked, so an ls-remote answered after Cairn's own publication
    // is ordered behind it.
    let observation = registry.observe();
    let answer = tokio::time::timeout(
        timeout,
        tokio::task::spawn_blocking(move || {
            let has_origin = git
                .remote_get_url(&repo)
                .ok()
                .is_some_and(|url| !url.trim().is_empty());
            has_origin.then(|| git.ls_remote_branches(&repo, "origin", &asked))
        }),
    )
    .await;
    let failed = |message: &str| {
        for branch in branches {
            registry.record_check_error(project_id, branch, message, observation);
        }
    };
    match answer {
        Ok(Ok(None)) => {
            for branch in branches {
                registry.record_no_origin(project_id, branch, observation);
            }
        }
        Ok(Ok(Some(Ok(tips)))) => {
            for branch in branches {
                match tips.get(branch) {
                    Some(tip) => {
                        if registry.record_check(
                            project_id,
                            branch,
                            Some(tip.clone()),
                            Source::Poll,
                            observation,
                        ) {
                            sync_if_behind(orch, project_id, branch, tip, Source::Poll).await;
                        }
                    }
                    None => registry.record_absent(project_id, branch, observation),
                }
            }
        }
        Ok(Ok(Some(Err(error)))) => failed(&error),
        Ok(Err(error)) => failed(&format!("ls-remote task failed: {error}")),
        Err(_) => failed(&format!(
            "git ls-remote origin did not answer within {}s",
            timeout.as_secs()
        )),
    }
}

async fn project_repo_path(orch: &Orchestrator, project_id: &str) -> Option<PathBuf> {
    crate::orchestrator::base_advance::load_project_repo_path(&orch.db, project_id)
        .await
        .ok()
        .flatten()
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
}

async fn project_default_branch(orch: &Orchestrator, project_id: &str) -> Option<String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .ok()?;
    crate::orchestrator::base_advance::load_project_default_branch(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await
    .ok()
    .flatten()
}

pub async fn revision_label(
    orch: &Orchestrator,
    project_id: &str,
    rev: &str,
    default_branch: &str,
    store: &Path,
    commit_id: &str,
) -> String {
    let state = orch.base_branch_sync.snapshot(project_id, rev);
    let tracked = rev == default_branch || state.is_some();
    let tip = state.as_ref().and_then(|state| state.remote_tip.clone());
    let stamp = cairn_vcs::commit_stamp(store, commit_id, tip.as_deref())
        .await
        .ok();
    let freshness = tracked.then(|| Freshness {
        state,
        served_contains_tip: stamp.as_ref().and_then(|stamp| stamp.contains),
    });
    format_revision_label(
        rev,
        commit_id,
        stamp.map(|stamp| stamp.committed_at),
        Utc::now(),
        freshness.as_ref(),
    )
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Freshness {
    pub state: Option<BranchSync>,
    pub served_contains_tip: Option<bool>,
}

pub(crate) fn format_revision_label(
    rev: &str,
    commit_id: &str,
    committed_at: Option<i64>,
    now: DateTime<Utc>,
    freshness: Option<&Freshness>,
) -> String {
    let coordinate = format!("{rev}@{}", short(commit_id));
    let committed = committed_at
        .map(|at| format!(" committed {} ago", age(now.timestamp() - at)))
        .unwrap_or_default();
    let Some(freshness) = freshness else {
        return format!("{coordinate}{committed}");
    };
    let state = freshness.state.clone().unwrap_or_default();
    if state.no_origin {
        return format!("{coordinate}{committed}, no origin remote");
    }
    let since = |at: DateTime<Utc>| (now - at).num_seconds();
    if let Some(tip) = state
        .remote_tip
        .as_deref()
        .filter(|_| freshness.served_contains_tip != Some(true))
    {
        return format!(
            "{coordinate} STALE: origin {rev} is {} ({})",
            short(tip),
            stale_reason(&state, now)
        );
    }
    let checked = match state.checked_at {
        Some(at) => format!(", origin checked {} ago", age(since(at))),
        None => ", origin not checked since launch".to_string(),
    };
    let failing = state
        .last_error
        .as_ref()
        .filter(|error| state.checked_at.is_none_or(|at| error.at > at))
        .map(|error| {
            format!(
                " (last check failed {} ago: {})",
                age(since(error.at)),
                excerpt(&error.message)
            )
        })
        .unwrap_or_default();
    format!("{coordinate}{committed}{checked}{failing}")
}

#[doc(hidden)]
pub fn stale_reason(state: &BranchSync, now: DateTime<Utc>) -> String {
    let since = |at: DateTime<Utc>| (now - at).num_seconds();
    if let Some(started) = state.sync_started_at {
        format!("sync in progress {}", elapsed(since(started)))
    } else if let Some(error) = &state.last_error {
        if is_origin_take_refusal(error) {
            return format!("fast-forward refused: {}", error.message);
        }
        let step = match error.phase {
            Phase::Check => "origin check",
            Phase::Sync => "sync",
        };
        format!(
            "{step} failed {} ago: {}",
            age(since(error.at)),
            excerpt(&error.message)
        )
    } else {
        "sync pending".to_string()
    }
}

#[doc(hidden)]
pub fn short(commit_id: &str) -> &str {
    commit_id.get(..8).unwrap_or(commit_id)
}

fn age(seconds: i64) -> String {
    let seconds = seconds.max(0);
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3_599 => format!("{}m", seconds / 60),
        3_600..=86_399 => format!("{}h", seconds / 3_600),
        _ => format!("{}d", seconds / 86_400),
    }
}

fn elapsed(seconds: i64) -> String {
    let seconds = seconds.max(0);
    if (60..3_600).contains(&seconds) && seconds % 60 != 0 {
        format!("{}m{}s", seconds / 60, seconds % 60)
    } else {
        age(seconds)
    }
}

fn excerpt(message: &str) -> String {
    let line = message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default();
    if line.chars().count() > ERROR_EXCERPT_CHARS {
        let cut: String = line.chars().take(ERROR_EXCERPT_CHARS).collect();
        format!("{cut}…")
    } else {
        line.to_string()
    }
}
