use cairn_core_base::library_roots;
use cairn_core_base::project_source_context::ProjectSourceContext;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use super::predicate::{scope_exclusion, ThreadScope};
use super::{Fact, TriggerClause};
use crate::config::{routes::FileRoute, ConfigResult};
use crate::orchestrator::Orchestrator;

pub(crate) const INDEX_TTL_SECS: i64 = 30;

#[derive(Clone, Default)]
pub struct FactLogHandle {
    pub(crate) notify: Arc<Notify>,
    pub(crate) route_notify: Arc<Notify>,
    pub index: Arc<TriggerIndex>,
}

pub fn invalidate_trigger_index(orch: &Orchestrator) {
    orch.fact_log.index.invalidate();
}

pub struct RouteSet {
    routes: Vec<FileRoute>,
    by_source: HashMap<String, Vec<usize>>,
}

impl RouteSet {
    fn build(results: Vec<ConfigResult<FileRoute>>) -> Self {
        let routes: Vec<FileRoute> = results
            .into_iter()
            .filter_map(|result| match result {
                ConfigResult::Ok(route) if route.definition.enabled => Some(route),
                _ => None,
            })
            .collect();
        let mut by_source: HashMap<String, Vec<usize>> = HashMap::new();
        for (position, route) in routes.iter().enumerate() {
            let mut sources: Vec<&str> = route
                .definition
                .triggers()
                .filter_map(|clause| clause.get("fact").and_then(serde_json::Value::as_str))
                .collect();
            sources.sort_unstable();
            sources.dedup();
            for source in sources {
                by_source
                    .entry(source.to_owned())
                    .or_default()
                    .push(position);
            }
        }
        Self { routes, by_source }
    }

    pub fn routes_for(&self, source: &str) -> impl Iterator<Item = &FileRoute> {
        self.by_source
            .get(source)
            .into_iter()
            .flatten()
            .map(|&position| &self.routes[position])
    }

    pub(crate) fn clauses_for<'s>(
        &'s self,
        source: &'s str,
    ) -> impl Iterator<Item = &'s TriggerClause> + 's {
        self.routes_for(source).flat_map(move |route| {
            route.definition.triggers().filter(move |clause| {
                clause.get("fact").and_then(serde_json::Value::as_str) == Some(source)
            })
        })
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ThreadConsumer {
    #[doc(hidden)]
    pub job_id: String,
    #[doc(hidden)]
    pub project_id: Option<String>,
    #[doc(hidden)]
    pub project_key: Option<String>,
    pub(crate) clause_ref: String,
    pub(crate) clause: TriggerClause,
}

impl ThreadConsumer {
    pub(crate) fn scope<'a>(&'a self, row_project_id: Option<&'a str>) -> ThreadScope<'a> {
        ThreadScope {
            home_project_id: self.project_id.as_deref(),
            home_project_key: self.project_key.as_deref(),
            row_project_id,
        }
    }

    pub(crate) fn admits(&self, fact: &Fact<'_>, row_project_id: Option<&str>) -> bool {
        scope_exclusion(
            self.clause.get("project"),
            fact,
            &self.scope(row_project_id),
        )
        .is_none()
    }
}

pub(crate) type ThreadConsumers = HashMap<String, Vec<ThreadConsumer>>;

type SubscriptionFingerprint = Vec<(String, String)>;
type CachedThreads = (SubscriptionFingerprint, Arc<ThreadConsumers>);
type RouteCacheKey = Option<(String, PathBuf)>;

struct Cached<T> {
    generation: u64,
    loaded_at: i64,
    value: Arc<T>,
}

impl<T> Cached<T> {
    fn fresh(&self, generation: u64, now: i64) -> Option<Arc<T>> {
        (self.generation == generation
            && (0..INDEX_TTL_SECS).contains(&now.saturating_sub(self.loaded_at)))
        .then(|| self.value.clone())
    }
}

#[derive(Default)]
pub struct TriggerIndex {
    generation: AtomicU64,
    routes: Mutex<HashMap<RouteCacheKey, Cached<RouteSet>>>,
    threads: tokio::sync::Mutex<Option<CachedThreads>>,
}

impl TriggerIndex {
    pub(crate) fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
    }

    pub fn routes(
        &self,
        config_dir: &Path,
        project: Option<&ProjectSourceContext>,
        now: i64,
    ) -> Result<Arc<RouteSet>, String> {
        let generation = self.generation.load(Ordering::SeqCst);
        let roots = library_roots::roots(config_dir, project);
        let key = project.map(|project| {
            (
                project.project_id.clone(),
                roots
                    .project
                    .as_ref()
                    .map_or_else(PathBuf::new, |layer| layer.definitions_root.clone()),
            )
        });
        if let Some(set) = self
            .routes
            .lock()
            .expect("route index poisoned")
            .get(&key)
            .and_then(|cached| cached.fresh(generation, now))
        {
            return Ok(set);
        }
        let set = Arc::new(RouteSet::build(crate::config::routes::list_routes(&roots)?));
        self.routes.lock().expect("route index poisoned").insert(
            key,
            Cached {
                generation,
                loaded_at: now,
                value: set.clone(),
            },
        );
        Ok(set)
    }

    #[doc(hidden)]
    pub async fn threads(
        &self,
        db: &cairn_core_base::storage::LocalDb,
    ) -> Result<Arc<ThreadConsumers>, String> {
        // WHY: A job's project cannot change, so per-row cache freshness
        // can be checked without joining the project table.
        let live = db
            .query_all(
                "SELECT job_id, source_ref FROM wake_subscriptions
                  WHERE source_kind = 'fact' AND state != 'unsubscribed' AND source_ref IS NOT NULL
                  ORDER BY job_id, id",
                (),
                |row| {
                    Ok((
                        cairn_core_base::storage::RowExt::text(row, 0)?,
                        cairn_core_base::storage::RowExt::text(row, 1)?,
                    ))
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        let mut slot = self.threads.lock().await;
        if let Some((cached, consumers)) = slot.as_ref() {
            if *cached == live {
                return Ok(consumers.clone());
            }
        }
        let rows = db
            .query_all(
                "SELECT s.job_id, p.id, p.key, s.source_ref
                   FROM wake_subscriptions s
                   LEFT JOIN jobs j ON j.id = s.job_id
                   LEFT JOIN issues i ON i.id = j.issue_id
                   LEFT JOIN projects p ON p.id = COALESCE(i.project_id, j.project_id)
                  WHERE s.source_kind = 'fact' AND s.state != 'unsubscribed' AND s.source_ref IS NOT NULL
                  ORDER BY s.job_id, s.id",
                (),
                |row| {
                    Ok((
                        cairn_core_base::storage::RowExt::text(row, 0)?,
                        cairn_core_base::storage::RowExt::opt_text(row, 1)?,
                        cairn_core_base::storage::RowExt::opt_text(row, 2)?,
                        cairn_core_base::storage::RowExt::text(row, 3)?,
                    ))
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        let parsed: SubscriptionFingerprint = rows
            .iter()
            .map(|(job_id, _, _, clause_ref)| (job_id.clone(), clause_ref.clone()))
            .collect();
        let mut consumers: ThreadConsumers = HashMap::new();
        for (job_id, project_id, project_key, clause_ref) in rows {
            let Ok(clause) = serde_json::from_str::<TriggerClause>(&clause_ref) else {
                log::warn!("skipping unreadable fact trigger subscription for job {job_id}");
                continue;
            };
            let Some(source) = clause
                .get("fact")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
            else {
                continue;
            };
            consumers.entry(source).or_default().push(ThreadConsumer {
                job_id,
                project_id,
                project_key,
                clause_ref,
                clause,
            });
        }
        let consumers = Arc::new(consumers);
        *slot = Some((parsed, consumers.clone()));
        Ok(consumers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cached_route_set_expires_on_the_given_clock_not_the_wall_clock() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("routes")).unwrap();
        let index = TriggerIndex::default();
        let reads = || crate::config::routes::ROUTE_DIR_READS.with(std::cell::Cell::get);
        let before = reads();
        let read_at = |now: i64| {
            index.routes(temp.path(), None, now).unwrap();
            reads() - before
        };

        assert_eq!(read_at(1_000), 1, "the first lookup reads the directory");
        assert_eq!(
            read_at(1_000 + INDEX_TTL_SECS - 1),
            1,
            "inside the TTL the cached set is reused"
        );
        assert_eq!(
            read_at(1_000 + INDEX_TTL_SECS),
            2,
            "at the TTL the set is read again"
        );
        assert_eq!(
            read_at(1_000),
            3,
            "a clock that stepped backwards reloads rather than trusting the entry"
        );
        index.invalidate();
        assert_eq!(read_at(1_000), 4, "an invalidation reloads at once");
    }
}
