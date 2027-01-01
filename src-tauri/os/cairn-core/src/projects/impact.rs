use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use cairn_common::home_retention::IMPACT_GRAPHS_DIR;
use cairn_common::protocol::CallbackRequest;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_impact::ImpactGraph;
use tokio::sync::{Notify, Semaphore};

use crate::orchestrator::Orchestrator;
use crate::projects::codemap::head_commit;

const MAX_LOADED: usize = 4;
const MAX_LEARNING_RUNS: usize = 128;
const MAX_GAPS_PER_QUERY: usize = 12;
const LEARNING_WINDOW: Duration = Duration::from_secs(300);

struct Neighborhood {
    at: Instant,
    project: String,
    db: Arc<LocalDb>,
    seeds: Vec<String>,
    covered: HashSet<String>,
    cwd: String,
    callback: Option<String>,
    remaining: usize,
}
const IDLE: Duration = Duration::from_secs(30 * 60);
const SWEEP_EVERY: Duration = Duration::from_secs(5 * 60);
const FIRST_GRAPH_WAIT: Duration = Duration::from_secs(3);
const MAX_REFRESH_ROUNDS: usize = 5;
const FILE_SUFFIX: &str = ".json.zst";

struct Slot {
    graph: Option<Arc<ImpactGraph>>,
    used: Instant,
    refreshing: bool,
    error: Option<String>,
}

impl Default for Slot {
    fn default() -> Self {
        Self {
            graph: None,
            used: Instant::now(),
            refreshing: false,
            error: None,
        }
    }
}

pub(crate) struct ImpactGraphs {
    slots: Mutex<HashMap<String, Slot>>,
    neighborhoods: Mutex<HashMap<String, Neighborhood>>,
    building: Semaphore,
    settled: Notify,
    sweeping: AtomicBool,
}

impl Default for ImpactGraphs {
    fn default() -> Self {
        Self {
            slots: Mutex::default(),
            neighborhoods: Mutex::default(),
            building: Semaphore::new(1),
            settled: Notify::new(),
            sweeping: AtomicBool::new(false),
        }
    }
}

impl ImpactGraphs {
    fn slots(&self) -> MutexGuard<'_, HashMap<String, Slot>> {
        self.slots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn graph(&self, project_id: &str) -> Option<Arc<ImpactGraph>> {
        let mut slots = self.slots();
        let slot = slots.get_mut(project_id)?;
        slot.used = Instant::now();
        slot.graph.clone()
    }

    fn publish(&self, project_id: &str, graph: Arc<ImpactGraph>) {
        let mut slots = self.slots();
        let slot = slots.entry(project_id.to_string()).or_default();
        slot.graph = Some(graph);
        slot.used = Instant::now();
        while slots.values().filter(|slot| slot.graph.is_some()).count() > MAX_LOADED {
            let oldest = slots
                .iter()
                .filter(|(id, slot)| slot.graph.is_some() && id.as_str() != project_id)
                .min_by_key(|(_, slot)| slot.used)
                .map(|(id, _)| id.clone());
            let Some(slot) = oldest.and_then(|id| slots.get_mut(&id)) else {
                break;
            };
            slot.graph = None;
        }
        drop(slots);
        self.settled.notify_waiters();
    }

    fn claim(&self, project_id: &str) -> bool {
        let mut slots = self.slots();
        let slot = slots.entry(project_id.to_string()).or_default();
        if slot.refreshing {
            return false;
        }
        slot.refreshing = true;
        slot.error = None;
        true
    }

    fn drop_idle(&self, idle: Duration) -> bool {
        let mut slots = self.slots();
        slots.retain(|_, slot| slot.refreshing || slot.used.elapsed() < idle);
        !slots.is_empty()
    }
}

struct Refreshing {
    graphs: Arc<ImpactGraphs>,
    project_id: String,
    error: Option<String>,
}

impl Drop for Refreshing {
    fn drop(&mut self) {
        if let Some(slot) = self.graphs.slots().get_mut(&self.project_id) {
            slot.refreshing = false;
            slot.error = self.error.take();
        }
        self.graphs.settled.notify_waiters();
    }
}

pub enum ImpactView {
    Ready {
        graph: Arc<ImpactGraph>,
        repo: PathBuf,
        newer: Option<String>,
    },
    Warming {
        head: String,
    },
    Unavailable {
        reason: String,
    },
}

pub async fn current(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
) -> Result<ImpactView, String> {
    let (repo_path, default_branch) = db
        .query_one(
            "SELECT COALESCE(repo_path, ''), COALESCE(default_branch, '') FROM projects WHERE id = ?1",
            params![project_id],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("Failed to load project repository: {error}"))?;
    if repo_path.is_empty() || default_branch.is_empty() {
        return Ok(ImpactView::Unavailable {
            reason: "the project has no repository checkout".to_string(),
        });
    }
    let repo = PathBuf::from(&repo_path);
    let head = match head_commit(orch, &repo, &default_branch).await {
        Ok(head) => head,
        Err(error) => {
            return Ok(ImpactView::Unavailable {
                reason: format!("`{default_branch}` could not be resolved: {error}"),
            })
        }
    };
    let graphs = &orch.impact_graphs;
    let deadline = tokio::time::Instant::now() + FIRST_GRAPH_WAIT;
    let mut asked = false;
    loop {
        let settled = graphs.settled.notified();
        tokio::pin!(settled);
        settled.as_mut().enable();
        let graph = graphs.graph(project_id);
        let current = graph.as_ref().is_some_and(|graph| graph.commit() == head);
        if !current && !asked {
            spawn_refresh(orch, project_id, &repo_path, &default_branch);
            asked = true;
        }
        if let Some(graph) = graph {
            return Ok(ImpactView::Ready {
                newer: (!current).then_some(head),
                graph,
                repo,
            });
        }
        let failed = graphs
            .slots()
            .get(project_id)
            .filter(|slot| !slot.refreshing)
            .and_then(|slot| slot.error.clone());
        if let Some(error) = failed {
            return Ok(ImpactView::Unavailable {
                reason: format!("building the graph failed: {error}"),
            });
        }
        if tokio::time::timeout_at(deadline, settled).await.is_err() {
            return Ok(ImpactView::Warming { head });
        }
    }
}

pub fn readable(orch: &Orchestrator, repo: &Path) -> impl Fn(&str) -> bool + Send + Sync + 'static {
    let reads = crate::authorization::protected::ProjectReads::new(
        &orch.config_dir,
        orch.sandbox_deny_read(),
        repo,
    );
    move |path| !reads.refuses(path)
}

pub async fn remember_exploration<'a>(
    orch: &Orchestrator,
    request: &CallbackRequest,
    project_id: &str,
    seeds: &[String],
    offered: impl Iterator<Item = &'a str>,
) {
    let Ok((run, db)) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await
    else {
        return;
    };
    if run.project_id != project_id || request.cwd.is_empty() || request.cwd.len() > 4096 {
        return;
    }
    let mut neighborhoods = orch
        .impact_graphs
        .neighborhoods
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    neighborhoods.retain(|_, n| n.at.elapsed() < LEARNING_WINDOW);
    let seeds: Vec<_> = seeds
        .iter()
        .filter(|path| path.len() <= 1024)
        .take(cairn_impact::MAX_CONTEXT_FILES)
        .cloned()
        .collect();
    if seeds.is_empty() {
        neighborhoods.remove(&run.run_id);
        return;
    }
    if neighborhoods.len() == MAX_LEARNING_RUNS && !neighborhoods.contains_key(&run.run_id) {
        if let Some(oldest) = neighborhoods
            .iter()
            .min_by_key(|(_, n)| n.at)
            .map(|(key, _)| key.clone())
        {
            neighborhoods.remove(&oldest);
        }
    }
    let covered = offered
        .take(100)
        .filter(|path| path.len() <= 1024)
        .map(str::to_owned)
        .chain(seeds.iter().cloned())
        .collect();
    neighborhoods.insert(
        run.run_id,
        Neighborhood {
            at: Instant::now(),
            project: run.project_id,
            db,
            seeds,
            covered,
            cwd: request.cwd.clone(),
            callback: request.callback_id.clone(),
            remaining: MAX_GAPS_PER_QUERY,
        },
    );
}

pub async fn observe_gap_read(
    orch: &Orchestrator,
    request: &CallbackRequest,
    project_id: &str,
    repo_path: &str,
) {
    let Some(run_id) = request.run_id.as_deref() else {
        return;
    };
    if !cairn_impact::is_code(repo_path) || repo_path.len() > 1024 {
        return;
    }
    let observation = {
        let mut neighborhoods = orch
            .impact_graphs
            .neighborhoods
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(n) = neighborhoods.get_mut(run_id) else {
            return;
        };
        if n.at.elapsed() >= LEARNING_WINDOW || n.remaining == 0 {
            neighborhoods.remove(run_id);
            return;
        }
        if n.cwd != request.cwd
            || n.project != project_id
            || n.covered.contains(repo_path)
            || (n.callback.is_some() && n.callback == request.callback_id)
        {
            return;
        }
        n.covered.insert(repo_path.to_owned());
        n.remaining -= 1;
        (n.db.clone(), n.project.clone(), n.seeds.clone())
    };
    let (db, project, seeds) = observation;
    if let Err(error) = cairn_db::living_impact::observe(
        &db,
        &project,
        &seeds,
        repo_path,
        chrono::Utc::now().timestamp(),
    )
    .await
    {
        tracing::debug!(%error, "could not record impact follow-up read");
    }
}

fn graph_file(config_dir: &Path, project_id: &str) -> PathBuf {
    config_dir
        .join(IMPACT_GRAPHS_DIR)
        .join(format!("{project_id}{FILE_SUFFIX}"))
}

pub(crate) fn note_base_advance(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    default_branch: &str,
) {
    if graph_file(&orch.config_dir, project_id).exists() {
        spawn_refresh(orch, project_id, repo_path, default_branch);
    }
}

fn spawn_refresh(orch: &Orchestrator, project_id: &str, repo_path: &str, default_branch: &str) {
    if repo_path.is_empty() || default_branch.is_empty() || !orch.impact_graphs.claim(project_id) {
        return;
    }
    let mut refreshing = Refreshing {
        graphs: orch.impact_graphs.clone(),
        project_id: project_id.to_string(),
        error: None,
    };
    let (orch, repo, default_branch) = (
        orch.clone(),
        PathBuf::from(repo_path),
        default_branch.to_string(),
    );
    cairn_common::task::spawn(async move {
        if let Err(error) = refresh(&orch, &refreshing.project_id, &repo, &default_branch).await {
            log::warn!("impact graph of project {}: {error}", refreshing.project_id);
            refreshing.error = Some(error);
        }
        drop(refreshing);
        sweep_idle(&orch.impact_graphs);
    });
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| format!("impact graph task failed: {error}"))?
}

async fn refresh(
    orch: &Orchestrator,
    project_id: &str,
    repo: &Path,
    default_branch: &str,
) -> Result<(), String> {
    let graphs = &orch.impact_graphs;
    let _building = graphs
        .building
        .acquire()
        .await
        .map_err(|error| error.to_string())?;
    let file = graph_file(&orch.config_dir, project_id);
    let mut previous = graphs.graph(project_id);
    if previous.is_none() && file.exists() {
        let stored = file.clone();
        match blocking(move || ImpactGraph::load(&stored)).await {
            Ok(graph) => {
                let graph = Arc::new(graph);
                graphs.publish(project_id, graph.clone());
                previous = Some(graph);
            }
            Err(error) => log::warn!("impact graph of project {project_id} is rebuilt: {error}"),
        }
    }
    for _ in 0..MAX_REFRESH_ROUNDS {
        let head = head_commit(orch, repo, default_branch).await?;
        if previous
            .as_ref()
            .is_some_and(|graph| graph.commit() == head)
        {
            break;
        }
        let (repo, file) = (repo.to_path_buf(), file.clone());
        let started = Instant::now();
        let updating = previous.is_some();
        let graph = blocking(move || {
            let updated = previous.and_then(|graph| {
                graph
                    .update(&repo, &head)
                    .map_err(|error| log::warn!("impact graph update failed, rebuilding: {error}"))
                    .ok()
            });
            let graph = match updated {
                Some(graph) => graph,
                None => ImpactGraph::build(&repo, &head)?,
            };
            if let Err(error) = graph.save(&file) {
                log::warn!("impact graph was not stored: {error}");
            }
            Ok(Arc::new(graph))
        })
        .await?;
        log::info!(
            "impact graph of project {project_id} {} at {}: {} files in {} ms",
            if updating { "updated" } else { "built" },
            graph.commit(),
            graph.file_count(),
            started.elapsed().as_millis()
        );
        graphs.publish(project_id, graph.clone());
        previous = Some(graph);
    }
    remove_orphans(orch).await;
    Ok(())
}

async fn remove_orphans(orch: &Orchestrator) {
    let mut kept = HashSet::new();
    for db in orch.db.all_dbs().await {
        match cairn_core_base::projects::crud::list_db(&db).await {
            Ok(projects) => kept.extend(
                projects
                    .into_iter()
                    .map(|project| format!("{}{FILE_SUFFIX}", project.id)),
            ),
            Err(error) => {
                log::warn!("impact graphs were not swept: {error}");
                return;
            }
        }
    }
    let dir = orch.config_dir.join(IMPACT_GRAPHS_DIR);
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if !kept.contains(entry.file_name().to_string_lossy().as_ref()) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn sweep_idle(graphs: &Arc<ImpactGraphs>) {
    if graphs.sweeping.swap(true, Ordering::SeqCst) {
        return;
    }
    let graphs = graphs.clone();
    cairn_common::task::spawn(async move {
        loop {
            tokio::time::sleep(SWEEP_EVERY).await;
            if !graphs.drop_idle(IDLE) {
                break;
            }
        }
        graphs.sweeping.store(false, Ordering::SeqCst);
    });
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    #[derive(Default)]
    pub struct Graphs(Arc<ImpactGraphs>);

    impl Graphs {
        pub fn of(orch: &Orchestrator) -> Self {
            Self(orch.impact_graphs.clone())
        }

        pub fn claim(&self, project_id: &str) -> bool {
            self.0.claim(project_id)
        }

        pub fn finish(&self, project_id: &str, error: Option<&str>) {
            drop(Refreshing {
                graphs: self.0.clone(),
                project_id: project_id.to_string(),
                error: error.map(str::to_string),
            });
        }

        pub fn error(&self, project_id: &str) -> Option<String> {
            self.0.slots()[project_id].error.clone()
        }

        pub fn projects(&self) -> Vec<String> {
            self.0.slots().keys().cloned().collect()
        }

        pub fn drop_idle(&self, idle: Duration) -> bool {
            self.0.drop_idle(idle)
        }

        pub async fn hold_builds(&self) -> tokio::sync::SemaphorePermit<'_> {
            self.0.building.acquire().await.unwrap()
        }
    }

    pub fn note_base_advance(
        orch: &Orchestrator,
        project_id: &str,
        repo_path: &str,
        default_branch: &str,
    ) {
        super::note_base_advance(orch, project_id, repo_path, default_branch);
    }
}
