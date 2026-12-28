use serde::{Deserialize, Serialize};

use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeProjection {
    pub base_commit_sha: String,
    pub computed_at: i64,
    pub files: Vec<TreeFile>,
    pub imports: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeFile {
    pub path: String,
    pub language: String,
    pub line_count: u32,
    pub size_bytes: u64,
}

pub struct CachedCodeMap {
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

pub async fn load_at_commit(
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

pub async fn imports_at_commit(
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

pub async fn load_newest(db: &LocalDb, project_id: &str) -> Result<Option<CachedCodeMap>, String> {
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

pub async fn store(db: &LocalDb, project_id: &str, map: &TreeProjection) -> Result<(), String> {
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

pub async fn invalidate(db: &LocalDb, project_id: &str) -> Result<u64, String> {
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "UPDATE codemap_cache SET invalidated_at = ?2
         WHERE project_id = ?1 AND invalidated_at IS NULL",
        params![project_id, now],
    )
    .await
    .map_err(|error| format!("Failed to invalidate code map: {error}"))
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
