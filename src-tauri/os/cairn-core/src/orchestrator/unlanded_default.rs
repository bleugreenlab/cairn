use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

use cairn_db::turso::params;

use crate::notifications::holds::{ExpectedRelease, Hold, HoldSource};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

const SOURCE: &str = "unlanded-default";

const CONFIRMING_POLLS: u32 = 2;

const NOTICE_THREADS: &[&str] = &["execution"];

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Comparison {
    Ahead { local: String, origin: String },
    NotAhead,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Incident {
    pub(crate) project_id: String,
    pub(crate) branch: String,
    pub local: String,
    pub(crate) origin: String,
    pub first_seen: i64,
    pub raised_at: Option<i64>,
    pub cleared_at: Option<i64>,
    pub waiting_since: Option<i64>,
    pub(crate) waiting_ended: Option<i64>,
    sightings: u32,
}

impl Incident {
    #[doc(hidden)]
    pub fn sighted(
        project_id: &str,
        branch: &str,
        local: String,
        origin: String,
        now: i64,
    ) -> Self {
        Self {
            project_id: project_id.to_string(),
            branch: branch.to_string(),
            local,
            origin,
            first_seen: now,
            raised_at: None,
            cleared_at: None,
            waiting_since: None,
            waiting_ended: None,
            sightings: 0,
        }
    }

    fn is_open(&self) -> bool {
        self.raised_at.is_some() && self.cleared_at.is_none()
    }

    fn is_waited_on(&self) -> bool {
        self.waiting_since.is_some() && self.waiting_ended.is_none()
    }

    fn released_at(&self) -> Option<i64> {
        match (self.cleared_at, self.waiting_ended) {
            (Some(cleared), Some(ended)) => Some(cleared.min(ended)),
            (cleared, ended) => cleared.or(ended),
        }
    }

    #[doc(hidden)]
    pub fn describe(&self) -> String {
        let branch = &self.branch;
        format!(
            "The store's `{branch}` is at `{local}`, ahead of origin's `{origin}` by commits no \
             landing produced: no merged pull request into `{branch}` ends at `{local}`, so \
             something committed straight onto the default branch. Until the store and origin \
             agree, every landing and base carry onto `{branch}` is refused. Inspect branches \
             already prepared onto that tip before resetting: resetting the default does not \
             remove the commits they already carry. Read them with `cairn:@/vcs/log?to={branch}` and decide: \
             publish them after review, or put the store's `{branch}` back on origin's tip.",
            local = short(&self.local),
            origin = short(&self.origin),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Change {
    None,
    Raised(Incident),
    Cleared(Incident),
}

#[derive(Default)]
#[doc(hidden)]
pub struct Sightings {
    state: Mutex<SightingState>,
}

type BranchKey = (String, String);

#[derive(Default)]
struct SightingState {
    incidents: HashMap<BranchKey, Incident>,
    refused: HashMap<BranchKey, BTreeSet<String>>,
}

impl Sightings {
    fn lock(&self) -> std::sync::MutexGuard<'_, SightingState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[doc(hidden)]
    pub fn note(&self, project_id: &str, branch: &str, comparison: Comparison, now: i64) -> Change {
        let mut state = self.lock();
        let SightingState {
            incidents: entries,
            refused,
        } = &mut *state;
        let key = (project_id.to_string(), branch.to_string());
        match comparison {
            Comparison::Unknown => Change::None,
            Comparison::NotAhead => {
                refused.remove(&key);
                match entries.get_mut(&key) {
                    Some(entry) if entry.is_open() => {
                        entry.cleared_at = Some(now);
                        Change::Cleared(entry.clone())
                    }
                    Some(entry) if entry.raised_at.is_none() => {
                        entries.remove(&key);
                        Change::None
                    }
                    _ => Change::None,
                }
            }
            Comparison::Ahead { local, origin } => {
                let entry = entries.entry(key.clone()).or_insert_with(|| {
                    Incident::sighted(project_id, branch, local.clone(), origin.clone(), now)
                });
                if entry.is_open() {
                    entry.local = local;
                    entry.origin = origin;
                    return Change::None;
                }
                if entry.local != local || entry.cleared_at.is_some() {
                    *entry = Incident::sighted(project_id, branch, local, origin, now);
                } else {
                    entry.origin = origin;
                }
                entry.sightings += 1;
                if entry.sightings < CONFIRMING_POLLS {
                    return Change::None;
                }
                entry.raised_at = Some(now);
                if refused.get(&key).is_some_and(|ids| !ids.is_empty()) {
                    entry.waiting_since = Some(now);
                }
                Change::Raised(entry.clone())
            }
        }
    }

    #[doc(hidden)]
    pub fn note_refused_landing(
        &self,
        project_id: &str,
        branch: &str,
        merge_request: &str,
        now: i64,
    ) -> bool {
        let mut state = self.lock();
        let key = (project_id.to_string(), branch.to_string());
        state
            .refused
            .entry(key.clone())
            .or_default()
            .insert(merge_request.to_string());
        match state.incidents.get_mut(&key) {
            Some(incident) if incident.is_open() && !incident.is_waited_on() => {
                incident.waiting_since = Some(now);
                incident.waiting_ended = None;
                true
            }
            _ => false,
        }
    }

    #[doc(hidden)]
    pub fn refused_landings(&self, project_id: &str, branch: &str) -> Vec<String> {
        self.lock()
            .refused
            .get(&(project_id.to_string(), branch.to_string()))
            .map(|ids| ids.iter().cloned().collect())
            .unwrap_or_default()
    }

    #[doc(hidden)]
    pub fn settle_refused(
        &self,
        project_id: &str,
        branch: &str,
        still_open: &HashSet<String>,
        now: i64,
    ) -> bool {
        let mut state = self.lock();
        let key = (project_id.to_string(), branch.to_string());
        let Some(ids) = state.refused.get_mut(&key) else {
            return false;
        };
        ids.retain(|id| still_open.contains(id));
        if !ids.is_empty() {
            return false;
        }
        state.refused.remove(&key);
        match state.incidents.get_mut(&key) {
            Some(incident) if incident.is_open() && incident.is_waited_on() => {
                incident.waiting_ended = Some(now);
                true
            }
            _ => false,
        }
    }

    #[doc(hidden)]
    pub fn reported(&self, project_id: &str, now: i64) -> Vec<Incident> {
        self.lock()
            .incidents
            .values()
            .filter(|incident| incident.project_id == project_id && incident.raised_at.is_some())
            .filter(|incident| incident.waiting_since.is_some())
            .filter(|incident| {
                incident
                    .released_at()
                    .is_none_or(|at| at >= now - crate::notifications::RECENT_WINDOW_SECS)
            })
            .cloned()
            .collect()
    }
}

pub(crate) async fn check(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    branch: &str,
) {
    let comparison = compare(orch, db, project_id, repo_path, branch).await;
    let now = orch.services.clock.now();
    match orch
        .base_branch_sync
        .unlanded
        .note(project_id, branch, comparison, now)
    {
        Change::None => {}
        Change::Cleared(incident) => {
            log::info!(
                "project {project_id}: the store's `{branch}` agrees with origin again (was `{}`)",
                short(&incident.local)
            );
            emit_holds(orch, project_id);
        }
        Change::Raised(incident) => {
            log::error!("project {project_id}: {}", incident.describe());
            emit_holds(orch, project_id);
            notify_threads(orch, db, &incident).await;
        }
    }
    settle_refused_landings(orch, db, project_id, branch, now).await;
}

async fn settle_refused_landings(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    now: i64,
) {
    let sightings = &orch.base_branch_sync.unlanded;
    if sightings.refused_landings(project_id, branch).is_empty() {
        return;
    }
    let open = db
        .query_all(
            "SELECT id FROM merge_requests
              WHERE project_id = ?1 AND target_branch = ?2 AND status = 'open'",
            params![project_id, branch],
            |row| row.text(0),
        )
        .await;
    match open {
        Ok(open) => {
            if sightings.settle_refused(project_id, branch, &open.into_iter().collect(), now) {
                emit_holds(orch, project_id);
            }
        }
        Err(error) => log::warn!(
            "project {project_id}: could not tell which refused landings into `{branch}` still \
             wait: {error}"
        ),
    }
}

pub(crate) fn landing_refused(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    merge_request: &str,
) {
    let now = orch.services.clock.now();
    if orch
        .base_branch_sync
        .unlanded
        .note_refused_landing(project_id, branch, merge_request, now)
    {
        emit_holds(orch, project_id);
    }
}

async fn compare(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    branch: &str,
) -> Comparison {
    let Some(origin) = orch
        .base_branch_sync
        .snapshot(project_id, branch)
        .and_then(|state| state.remote_tip)
    else {
        return Comparison::Unknown;
    };
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let coordinate = cairn_core_base::jj::store_base_revision(&store, branch);
    let Ok(local) = cairn_vcs::resolve_coordinate(&store, &coordinate).await else {
        return Comparison::Unknown;
    };
    compare_tips(db, project_id, &store, branch, local, origin).await
}

async fn compare_tips(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
    local: String,
    origin: String,
) -> Comparison {
    if local == origin {
        return Comparison::NotAhead;
    }
    let contains = |commit: String, ancestor: String| {
        let store = store.to_path_buf();
        async move {
            cairn_vcs::commit_stamp(&store, &commit, Some(&ancestor))
                .await
                .ok()
                .and_then(|stamp| stamp.contains)
        }
    };
    if contains(local.clone(), origin.clone()).await != Some(true) {
        return if contains(origin.clone(), local.clone()).await == Some(true) {
            Comparison::NotAhead
        } else {
            Comparison::Unknown
        };
    }
    match landed_by_a_merge(db, project_id, branch, &local).await {
        Ok(true) => Comparison::NotAhead,
        Ok(false) => Comparison::Ahead { local, origin },
        Err(error) => {
            log::warn!(
                "project {project_id}: could not tell whether `{branch}` was landed: {error}"
            );
            Comparison::Unknown
        }
    }
}

pub async fn refuse_base_carry(
    db: &LocalDb,
    project_id: &str,
    repo: &Path,
    store: &Path,
    branch: &str,
) -> Result<(), String> {
    let (repo_path, store_path, branch_name) =
        (repo.to_path_buf(), store.to_path_buf(), branch.to_string());
    let state = tokio::task::spawn_blocking(move || {
        let remotes = crate::env::git()
            .arg("remote")
            .current_dir(repo_path)
            .output()
            .map_err(|error| format!("read project remotes: {error}"))?;
        if !remotes.status.success() {
            return Err("could not establish whether the project has an origin remote".to_string());
        }
        if !String::from_utf8_lossy(&remotes.stdout)
            .lines()
            .any(|remote| remote == "origin")
        {
            return Ok(None);
        }
        cairn_core_base::jj::read_local_branch_state(&store_path, &branch_name).map(Some)
    })
    .await
    .map_err(|error| format!("read default base: {error}"))??;
    let Some(state) = state else {
        return Ok(());
    };
    if cairn_core_base::jj::declared_origin_authority(store).contains(branch) {
        if state.origin.is_some() {
            return Ok(());
        }
        return Err(format!(
            "base carry onto default `{branch}` is refused: its origin tip is unknown; \
             sync origin before retrying; the branch was left unchanged"
        ));
    }
    let (Some(local), Some(origin)) = (state.bookmark, state.origin) else {
        return Err(format!(
            "base carry onto default `{branch}` is refused: its store/origin equality is unknown; \
             sync origin before retrying; the branch was left unchanged"
        ));
    };
    if local == origin {
        return Ok(());
    }
    let comparison =
        compare_tips(db, project_id, store, branch, local.clone(), origin.clone()).await;
    if matches!(comparison, Comparison::NotAhead)
        && landed_by_a_merge(db, project_id, branch, &local).await?
        && cairn_vcs::commit_stamp(store, &local, Some(&origin))
            .await
            .map_err(|error| error.to_string())?
            .contains
            == Some(true)
    {
        return Ok(());
    }
    let reason = match comparison {
        Comparison::Ahead { .. } => "it carries commits no landing produced",
        Comparison::NotAhead => "origin sync has not settled",
        Comparison::Unknown => "their relationship could not be established",
    };
    Err(format!(
        "base carry onto default `{branch}` is refused: the store is at {local}, not origin's \
         {origin}; {reason}. Publish after review or restore the default to origin before \
         retrying; the branch was left unchanged"
    ))
}

#[doc(hidden)]
pub async fn landed_by_a_merge(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    commit: &str,
) -> Result<bool, String> {
    db.query_one(
        "SELECT EXISTS(SELECT 1 FROM merge_requests
                       WHERE project_id = ?1 AND status = 'merged'
                         AND target_branch = ?2 AND merged_commit = ?3)",
        params![project_id, branch, commit],
        |row| Ok(row.i64(0)? != 0),
    )
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn notify_threads(orch: &Orchestrator, db: &LocalDb, incident: &Incident) {
    let notice = format!("⛔ [Incident] {}", incident.describe());
    for name in NOTICE_THREADS {
        let (project_id, lookup) = (incident.project_id.clone(), name.to_string());
        let thread = db
            .read(move |conn| {
                let (project_id, lookup) = (project_id.clone(), lookup.clone());
                Box::pin(async move {
                    crate::threads::thread_id_by_home_conn(
                        conn,
                        &project_id,
                        &cairn_uri::ThreadHome::top(lookup.as_str()),
                    )
                    .await
                })
            })
            .await;
        let thread_id = match thread {
            Ok(Some(thread_id)) => thread_id,
            Ok(None) => continue,
            Err(error) => {
                log::warn!("unlanded default: could not resolve thread {name}: {error}");
                continue;
            }
        };
        if let Err(error) = crate::messages::delivery::append_thread_message(
            orch,
            db,
            &thread_id,
            crate::messages::delivery::ThreadSender::System {
                name: crate::messages::reporters::DEFAULT_BRANCH_WATCH.name,
                uri: crate::messages::reporters::DEFAULT_BRANCH_WATCH.uri,
            },
            &notice,
            crate::messages::reporters::DEFAULT_BRANCH_WATCH.urgency,
        )
        .await
        {
            log::warn!("unlanded default: could not tell thread {name}: {error}");
        }
    }
}

fn emit_holds(orch: &Orchestrator, project_id: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({
            "table": crate::notifications::HOLDS_TABLE,
            "projectId": project_id,
        }),
    );
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

#[doc(hidden)]
pub struct Notices {
    pub sightings: Weak<Sightings>,
}

impl HoldSource for Notices {
    fn name(&self) -> &'static str {
        SOURCE
    }

    fn holds(&self, project_id: &str) -> Vec<Hold> {
        let Some(sightings) = self.sightings.upgrade() else {
            return Vec::new();
        };
        sightings
            .reported(project_id, chrono::Utc::now().timestamp())
            .into_iter()
            .map(|incident| {
                let waiting_since = incident.waiting_since.unwrap_or(incident.first_seen);
                Hold {
                    id: format!(
                        "{SOURCE}:{}:{}:{waiting_since}",
                        incident.branch, incident.local
                    ),
                    project_id: Some(incident.project_id.clone()),
                    reason: incident.describe(),
                    expected_release: Some(ExpectedRelease::Text(format!(
                        "When the store's `{}` and origin's agree again, or no refused landing \
                         still waits on it",
                        incident.branch
                    ))),
                    override_label: None,
                    source_uri: None,
                    opened_at: waiting_since,
                    released_at: incident.released_at(),
                }
            })
            .collect()
    }
}

pub(crate) fn register(orch: &Orchestrator) {
    let sightings: &Arc<Sightings> = &orch.base_branch_sync.unlanded;
    orch.register_hold_source(Arc::new(Notices {
        sightings: Arc::downgrade(sightings),
    }));
}
