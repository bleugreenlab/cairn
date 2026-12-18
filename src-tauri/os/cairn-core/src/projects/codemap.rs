use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use cairn_symbols::symbols::dependency::import_graph;

use crate::orchestrator::Orchestrator;
use cairn_core_base::services::GitClient;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

pub const CHURN_WINDOW_DAYS: i64 = 60;

const MAX_REFRESH_ROUNDS: usize = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeMap {
    pub base_commit_sha: String,
    pub computed_at: i64,
    pub files: Vec<CodeMapFile>,
    pub imports: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodeMapFile {
    pub path: String,
    pub language: String,
    pub line_count: u32,
    pub size_bytes: u64,
    pub churn_additions: i64,
    pub churn_deletions: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TreeProjection {
    base_commit_sha: String,
    computed_at: i64,
    files: Vec<TreeFile>,
    imports: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TreeFile {
    path: String,
    language: String,
    line_count: u32,
    size_bytes: u64,
}

fn join_churn(tree: TreeProjection, churn: &HashMap<String, (i64, i64)>) -> CodeMap {
    CodeMap {
        base_commit_sha: tree.base_commit_sha,
        computed_at: tree.computed_at,
        files: tree
            .files
            .into_iter()
            .map(|file| {
                let (churn_additions, churn_deletions) =
                    churn.get(&file.path).copied().unwrap_or((0, 0));
                CodeMapFile {
                    path: file.path,
                    language: file.language,
                    line_count: file.line_count,
                    size_bytes: file.size_bytes,
                    churn_additions,
                    churn_deletions,
                }
            })
            .collect(),
        imports: tree.imports,
    }
}

pub(crate) struct CachedCodeMap {
    pub base_commit_sha: String,
    pub stale: bool,
    pub codemap_json: String,
}

const CACHE_COLUMNS: &str = "base_commit_sha, invalidated_at, codemap_json";

fn row_to_cached(row: &cairn_db::turso::Row) -> cairn_db::storage::DbResult<CachedCodeMap> {
    Ok(CachedCodeMap {
        base_commit_sha: row.text(0)?,
        stale: row.opt_i64(1)?.is_some(),
        codemap_json: row.text(2)?,
    })
}

pub(crate) async fn load_at_commit(
    db: &LocalDb,
    project_id: &str,
    base_commit_sha: &str,
) -> Result<Option<CachedCodeMap>, String> {
    db.query_opt(
        format!("SELECT {CACHE_COLUMNS} FROM codemap_cache WHERE project_id = ?1 AND base_commit_sha = ?2"),
        params![project_id, base_commit_sha],
        row_to_cached,
    )
    .await
    .map_err(|error| format!("Failed to load code map: {error}"))
}

pub(crate) async fn imports_at_commit(
    db: &LocalDb,
    project_id: &str,
    base_commit_sha: &str,
) -> Result<Option<Vec<(String, String)>>, String> {
    let Some(cached) = load_at_commit(db, project_id, base_commit_sha).await? else {
        return Ok(None);
    };
    let projection: TreeProjection = serde_json::from_str(&cached.codemap_json)
        .map_err(|error| format!("Failed to deserialize cached code map: {error}"))?;
    Ok(Some(projection.imports))
}

pub(crate) async fn load_newest(
    db: &LocalDb,
    project_id: &str,
) -> Result<Option<CachedCodeMap>, String> {
    db.query_opt(
        format!(
            "SELECT {CACHE_COLUMNS} FROM codemap_cache WHERE project_id = ?1 \
             ORDER BY computed_at DESC LIMIT 1"
        ),
        params![project_id],
        row_to_cached,
    )
    .await
    .map_err(|error| format!("Failed to load code map: {error}"))
}

async fn store(db: &LocalDb, project_id: &str, map: &TreeProjection) -> Result<(), String> {
    let json = serde_json::to_string(map)
        .map_err(|error| format!("Failed to serialize code map: {error}"))?;
    db.execute(
        "INSERT INTO codemap_cache (
             project_id, base_commit_sha, computed_at, invalidated_at,
             file_count, edge_count, codemap_json
         ) VALUES (?1, ?2, ?3, NULL, ?4, ?5, ?6)
         ON CONFLICT(project_id, base_commit_sha) DO UPDATE SET
             computed_at = excluded.computed_at,
             invalidated_at = NULL,
             file_count = excluded.file_count,
             edge_count = excluded.edge_count,
             codemap_json = excluded.codemap_json",
        params![
            project_id,
            map.base_commit_sha.as_str(),
            map.computed_at,
            map.files.len() as i64,
            map.imports.len() as i64,
            json.as_str()
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("Failed to store code map: {error}"))
}

pub(crate) async fn invalidate(db: &LocalDb, project_id: &str) -> Result<u64, String> {
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "UPDATE codemap_cache SET invalidated_at = ?2
         WHERE project_id = ?1 AND invalidated_at IS NULL",
        params![project_id, now],
    )
    .await
    .map_err(|error| format!("Failed to invalidate code map: {error}"))
}

async fn load_churn(
    db: &LocalDb,
    project_id: &str,
    since_unix_seconds: i64,
) -> Result<HashMap<String, (i64, i64)>, String> {
    let rows = db
        .query_all(
            "SELECT fc.file_path,
                    COALESCE(SUM(fc.additions), 0),
                    COALESCE(SUM(fc.deletions), 0)
               FROM file_changes fc
               JOIN jobs j ON j.id = fc.job_id
              WHERE j.project_id = ?1 AND fc.created_at >= ?2
              GROUP BY fc.file_path",
            params![project_id, since_unix_seconds],
            |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
        )
        .await
        .map_err(|error| format!("Failed to load code map churn: {error}"))?;
    Ok(rows
        .into_iter()
        .map(|(path, additions, deletions)| (path, (additions, deletions)))
        .collect())
}

struct CommitCheckout {
    git: Arc<dyn GitClient>,
    repo: PathBuf,
    path: PathBuf,
    repository_lock: Arc<tokio::sync::Mutex<()>>,
}

impl CommitCheckout {
    fn create(
        git: Arc<dyn GitClient>,
        repo: &Path,
        commit: &str,
        repository_lock: Arc<tokio::sync::Mutex<()>>,
    ) -> Result<Self, String> {
        let path = std::env::temp_dir().join(format!("cairn-codemap-{}", uuid::Uuid::new_v4()));
        // WHY: Fetch can see a placeholder HEAD while Git registers the detached worktree.
        let _repository = repository_lock.blocking_lock();
        let output = git.run(
            repo,
            vec![
                "worktree".to_string(),
                "add".to_string(),
                "--detach".to_string(),
                path.display().to_string(),
                commit.to_string(),
            ],
        )?;
        if !output.success {
            return Err(format!(
                "could not materialize {commit} for the code map: {}",
                output.stderr.trim()
            ));
        }
        drop(_repository);
        Ok(Self {
            git,
            repo: repo.to_path_buf(),
            path,
            repository_lock,
        })
    }
}

impl Drop for CommitCheckout {
    fn drop(&mut self) {
        let path = self.path.display().to_string();
        let _repository = self.repository_lock.blocking_lock();
        let _ = self.git.run(
            &self.repo,
            vec![
                "worktree".to_string(),
                "remove".to_string(),
                "--force".to_string(),
                path,
            ],
        );
        drop(_repository);
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

async fn compute_tree(
    orch: &Orchestrator,
    repo_root: &Path,
    base_commit_sha: &str,
) -> Result<TreeProjection, String> {
    let git = orch.services.git.clone();
    let repository_lock = crate::orchestrator::base_branch_sync::repository_lock(orch, repo_root);
    let repo = repo_root.to_path_buf();
    let commit = base_commit_sha.to_string();
    tokio::task::spawn_blocking(move || {
        let checkout = CommitCheckout::create(git, &repo, &commit, repository_lock)?;
        let graph = import_graph(&checkout.path);
        Ok(TreeProjection {
            base_commit_sha: commit,
            computed_at: chrono::Utc::now().timestamp(),
            files: graph
                .files
                .into_iter()
                .map(|file| TreeFile {
                    path: file.path,
                    language: file.language.to_string().to_lowercase(),
                    line_count: file.line_count,
                    size_bytes: file.size_bytes,
                })
                .collect(),
            imports: graph.edges,
        })
    })
    .await
    .map_err(|error| format!("code map walk task failed: {error}"))?
}

pub struct CodeMapView {
    pub map: Option<CodeMap>,
    pub stale: bool,
    pub head: Option<String>,
    pub unmappable: bool,
}

pub async fn current(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
) -> Result<CodeMapView, String> {
    let (repo_path, default_branch) = db
        .query_one(
            "SELECT COALESCE(repo_path, ''), COALESCE(default_branch, '') FROM projects WHERE id = ?1",
            params![project_id],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("Failed to load project repository: {error}"))?;
    if repo_path.is_empty() || default_branch.is_empty() {
        return Ok(CodeMapView {
            map: None,
            stale: false,
            head: None,
            unmappable: true,
        });
    }

    let head = head_commit(orch, Path::new(&repo_path), &default_branch)
        .await
        .ok();

    let current = match &head {
        Some(sha) => load_at_commit(db, project_id, sha)
            .await?
            .filter(|cached| !cached.stale),
        None => None,
    };
    let cached = match current {
        Some(cached) => Some(cached),
        None => {
            spawn_refresh(orch, project_id.to_string(), repo_path, default_branch);
            load_newest(db, project_id).await?
        }
    };

    let Some(cached) = cached else {
        return Ok(CodeMapView {
            map: None,
            stale: false,
            head,
            unmappable: false,
        });
    };
    let stale = cached.stale
        || head
            .as_deref()
            .is_some_and(|sha| sha != cached.base_commit_sha);
    let tree: TreeProjection = serde_json::from_str(&cached.codemap_json)
        .map_err(|error| format!("Stored code map could not be decoded: {error}"))?;
    let churn = load_churn(
        db,
        project_id,
        chrono::Utc::now().timestamp() - CHURN_WINDOW_DAYS * 24 * 60 * 60,
    )
    .await?;
    let map = join_churn(tree, &churn);
    Ok(CodeMapView {
        map: Some(map),
        stale,
        head,
        unmappable: false,
    })
}

pub(crate) async fn head_commit(
    orch: &Orchestrator,
    repo_root: &Path,
    branch: &str,
) -> Result<String, String> {
    let git = orch.services.git.clone();
    let repo = repo_root.to_path_buf();
    let branch = branch.to_string();
    let sha = tokio::task::spawn_blocking(move || git.rev_parse(&repo, vec![branch]))
        .await
        .map_err(|error| format!("code map head resolve task failed: {error}"))??;
    let sha = sha.trim().to_string();
    if sha.is_empty() {
        return Err("git rev-parse returned no commit".to_string());
    }
    Ok(sha)
}

fn claim(orch: &Orchestrator, project_id: &str) -> bool {
    orch.codemap_refresh_in_flight
        .lock()
        .unwrap()
        .insert(project_id.to_string())
}

fn release(orch: &Orchestrator, project_id: &str) {
    orch.codemap_refresh_in_flight
        .lock()
        .unwrap()
        .remove(project_id);
}

pub(crate) fn spawn_refresh(
    orch: &Orchestrator,
    project_id: String,
    repo_path: String,
    default_branch: String,
) {
    if repo_path.is_empty() || default_branch.is_empty() {
        return;
    }
    if !claim(orch, &project_id) {
        return;
    }
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let result = refresh(&orch, &project_id, &repo_path, &default_branch).await;
        release(&orch, &project_id);
        if let Err(error) = result {
            log::warn!("code map refresh for project {project_id} failed: {error}");
        }
    });
}

async fn refresh(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    default_branch: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let repo_root = PathBuf::from(repo_path);
    for _ in 0..MAX_REFRESH_ROUNDS {
        let sha = head_commit(orch, &repo_root, default_branch).await?;
        if load_at_commit(&db, project_id, &sha)
            .await?
            .is_some_and(|cached| !cached.stale)
        {
            return Ok(());
        }
        let tree = compute_tree(orch, &repo_root, &sha).await?;
        store(&db, project_id, &tree).await?;
    }
    log::warn!(
        "code map refresh for project {project_id} gave up after {MAX_REFRESH_ROUNDS} rounds; \
         the base advanced faster than the walk"
    );
    Ok(())
}

pub(crate) async fn note_base_advance(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &str,
    default_branch: &str,
) {
    if let Err(error) = invalidate(db, project_id).await {
        log::warn!("code map invalidation for project {project_id} failed: {error}");
    }
    spawn_refresh(
        orch,
        project_id.to_string(),
        repo_path.to_string(),
        default_branch.to_string(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    use tempfile::tempdir;

    fn tree() -> TreeProjection {
        TreeProjection {
            base_commit_sha: "abc123".to_string(),
            computed_at: 1_700_000_000,
            files: vec![
                TreeFile {
                    path: "src/lib.rs".to_string(),
                    language: "rust".to_string(),
                    size_bytes: 120,
                    line_count: 7,
                },
                TreeFile {
                    path: "web/app.tsx".to_string(),
                    language: "tsx".to_string(),
                    size_bytes: 40,
                    line_count: 3,
                },
            ],
            imports: vec![("web/app.tsx".to_string(), "src/lib.rs".to_string())],
        }
    }

    #[test]
    fn churn_joins_onto_the_walked_inventory_by_path() {
        let churn = HashMap::from([("src/lib.rs".to_string(), (30, 4))]);
        let map = join_churn(tree(), &churn);

        assert_eq!(map.files[0].churn_additions, 30);
        assert_eq!(map.files[0].churn_deletions, 4);
        assert_eq!(map.files[1].churn_additions, 0);
        assert_eq!(map.files[1].churn_deletions, 0);
    }

    #[test]
    fn the_payload_serializes_edges_as_pairs() {
        let map = join_churn(tree(), &HashMap::new());
        let json = serde_json::to_string(&map).unwrap();
        assert_eq!(serde_json::from_str::<CodeMap>(&json).unwrap(), map);
        assert!(json.contains(r#""imports":[["web/app.tsx","src/lib.rs"]]"#));
    }

    #[test]
    fn what_is_cached_carries_no_churn() {
        let stored = serde_json::to_string(&tree()).unwrap();
        assert!(!stored.contains("churn"), "{stored}");
    }

    async fn test_db() -> LocalDb {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("codemap.db"))
            .await
            .unwrap();
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-map', 'default', 'Map', 'MAP', '/tmp/map', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db
    }

    fn map_at(sha: &str) -> TreeProjection {
        TreeProjection {
            base_commit_sha: sha.to_string(),
            ..tree()
        }
    }

    #[tokio::test]
    async fn a_stored_map_is_addressed_by_the_commit_it_projects() {
        let db = test_db().await;
        store(&db, "p-map", &map_at("aaa")).await.unwrap();

        let cached = load_at_commit(&db, "p-map", "aaa").await.unwrap().unwrap();
        assert!(!cached.stale);
        assert_eq!(
            serde_json::from_str::<TreeProjection>(&cached.codemap_json).unwrap(),
            map_at("aaa")
        );
        assert!(load_at_commit(&db, "p-map", "bbb").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn invalidation_flags_the_stored_map_without_discarding_it() {
        let db = test_db().await;
        store(&db, "p-map", &map_at("aaa")).await.unwrap();

        assert_eq!(invalidate(&db, "p-map").await.unwrap(), 1);
        let cached = load_at_commit(&db, "p-map", "aaa").await.unwrap().unwrap();
        assert!(cached.stale);
        assert_eq!(
            serde_json::from_str::<TreeProjection>(&cached.codemap_json).unwrap(),
            map_at("aaa")
        );
        assert_eq!(invalidate(&db, "p-map").await.unwrap(), 0);
    }

    #[tokio::test]
    async fn recomputing_the_same_base_clears_its_stale_marker() {
        let db = test_db().await;
        store(&db, "p-map", &map_at("aaa")).await.unwrap();
        invalidate(&db, "p-map").await.unwrap();

        store(&db, "p-map", &map_at("aaa")).await.unwrap();
        let cached = load_at_commit(&db, "p-map", "aaa").await.unwrap().unwrap();
        assert!(!cached.stale);
    }

    #[tokio::test]
    async fn the_newest_map_is_the_fallback_while_the_current_base_is_computing() {
        let db = test_db().await;
        let mut older = map_at("aaa");
        older.computed_at = 100;
        let mut newer = map_at("bbb");
        newer.computed_at = 200;
        store(&db, "p-map", &older).await.unwrap();
        store(&db, "p-map", &newer).await.unwrap();

        let cached = load_newest(&db, "p-map").await.unwrap().unwrap();
        assert_eq!(cached.base_commit_sha, "bbb");
        assert!(load_at_commit(&db, "p-map", "aaa").await.unwrap().is_some());
    }
}
