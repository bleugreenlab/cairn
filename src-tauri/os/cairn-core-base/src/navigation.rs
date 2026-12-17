//! Compact navigation reads over the databases this runner can currently read.
//! A database handle is an authority; project rows in a different scope are not.
use crate::db::DbState;
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_db::models::SearchFilters;
use cairn_db::turso::params;
use cairn_uri::{build_issue_uri, build_thread_uri};
use serde::Serialize;

const NAVIGATION_METADATA_SQL: &str = "WITH metadata AS (
                SELECT 'issue' AS kind, i.id, p.id AS project_id, p.key AS project_key,
                       i.title, i.number, NULL AS name, i.updated_at,
                       'p/' || p.key || '/' || i.number AS uri
                  FROM issues i JOIN projects p ON p.id = i.project_id
                 WHERE p.id IN (SELECT value FROM json_each(?1))
                UNION ALL
                SELECT 'thread', t.id, p.id, p.key, t.name,
                       NULL, t.name, t.updated_at,
                       'p/' || p.key || '/' || t.name
                  FROM threads t JOIN projects p ON p.id = t.project_id
                 WHERE p.id IN (SELECT value FROM json_each(?1))
                   -- Top-level threads: a child thread is reached through its
                   -- parent until the palette learns the tree.
                   AND t.parent_thread_id IS NULL
            ), matches AS (
                SELECT *, CASE
                    WHEN (?5 AND (lower(uri) = ?6 OR lower(project_key || '/' || COALESCE(name, number)) = ?6))
                      OR lower(name) = ?2 OR CAST(number AS TEXT) = ?2 OR lower(title) = ?2 THEN 3
                    WHEN substr(lower(title), 1, length(?2)) = ?2
                      OR substr(lower(name), 1, length(?2)) = ?2 THEN 2
                    WHEN instr(lower(title), ?2) > 0 OR instr(lower(name), ?2) > 0 OR instr(replace(lower(name), '-', ' '), ?2) > 0
                      OR (?5 AND instr(lower(uri), ?6) > 0)
                      OR (kind = 'issue' AND id IN (SELECT value FROM json_each(?3))) THEN 1
                    ELSE 0 END AS match_rank
                  FROM metadata
                 WHERE instr(lower(title), ?2) > 0 OR instr(lower(name), ?2) > 0 OR instr(replace(lower(name), '-', ' '), ?2) > 0
                    OR (?5 AND instr(lower(uri), ?6) > 0)
                    OR (kind = 'issue' AND id IN (SELECT value FROM json_each(?3)))
            )
            SELECT kind, id, project_id, project_key, title, number, name, updated_at, match_rank
              FROM matches ORDER BY match_rank DESC, updated_at DESC, project_id, kind, id LIMIT ?4";

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NavigationMetadataResult {
    pub kind: String,
    pub id: String,
    pub project_id: String,
    pub project_key: String,
    pub title: String,
    pub uri: String,
    pub issue_number: Option<i32>,
    pub thread_name: Option<String>,
    pub updated_at: i64,
    pub match_rank: i32,
}

/// Scope index retrieval BEFORE its result limit.
pub async fn project_authority(db: &LocalDb) -> Result<Vec<String>, DbError> {
    db.query_all("SELECT id FROM projects ORDER BY id", (), |row| row.text(0))
        .await
}

/// Bounded metadata discovery, with no status or recency exclusion. The existing
/// title index contributes forgiving text matches; live SQL metadata supplies
/// identifiers, partial paths and thread fields absent from the content index.
pub async fn search_navigation_metadata(
    dbs: &DbState,
    query: &str,
    limit: Option<usize>,
) -> Result<Vec<NavigationMetadataResult>, String> {
    let query = query.trim().trim_start_matches('#');
    let limit = limit.unwrap_or(50).min(100);
    if query.is_empty() || limit == 0 {
        return Ok(Vec::new());
    }
    if query.len() > 512 {
        return Err("Navigation query exceeds 512 bytes".into());
    }
    let db = &dbs.local;
    let result: Result<Vec<NavigationMetadataResult>, String> = async {
        let projects = project_authority(db).await.map_err(|e| e.to_string())?;
        let indexed = dbs
            .search_index()
            .search_in_projects(
                query,
                Some(SearchFilters {
                    title_only: true,
                    content_types: Some(vec!["issue".into()]),
                    limit: Some(100),
                    ..Default::default()
                }),
                &projects,
            )
            .map_err(|e| e.to_string())?;
        let ids = serde_json::to_string(&indexed.iter().map(|hit| &hit.id).collect::<Vec<_>>())
            .map_err(|e| e.to_string())?;
        let projects_json = serde_json::to_string(&projects).map_err(|e| e.to_string())?;
        let needle = query.to_lowercase();
        let address = needle.strip_prefix("cairn://").unwrap_or(&needle);
        let address_query = needle.contains('/') || needle.chars().all(|c| c.is_ascii_digit());
        let rows = db
            .query_all(
                NAVIGATION_METADATA_SQL,
                params![
                    projects_json.as_str(),
                    needle.as_str(),
                    ids.as_str(),
                    limit as i64,
                    address_query,
                    address
                ],
                |row| {
                    let project_key = row.text(3)?;
                    let issue_number = row.opt_i64(5)?.map(|n| n as i32);
                    let thread_name = row.opt_text(6)?;
                    let uri = match (issue_number, thread_name.as_deref()) {
                        (Some(number), _) => build_issue_uri(&project_key, number),
                        (_, Some(name)) => {
                            build_thread_uri(&project_key, &cairn_uri::ThreadHome::top(name))
                        }
                        _ => return Err(DbError::Row("Navigation row has no address".into())),
                    };
                    Ok(NavigationMetadataResult {
                        kind: row.text(0)?,
                        id: row.text(1)?,
                        project_id: row.text(2)?,
                        project_key,
                        title: row.text(4)?,
                        uri,
                        issue_number,
                        thread_name,
                        updated_at: row.i64(7)?,
                        match_rank: row.i64(8)? as i32,
                    })
                },
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(rows)
    }
    .await;
    dbs.record_navigation_failure("metadata", result.as_ref().err().cloned())
        .await;
    let mut out = result.unwrap_or_default();
    out.sort_by(|a, b| {
        b.match_rank
            .cmp(&a.match_rank)
            .then(b.updated_at.cmp(&a.updated_at))
            .then(a.project_id.cmp(&b.project_id))
            .then(a.kind.cmp(&b.kind))
            .then(a.id.cmp(&b.id))
    });
    out.truncate(limit);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::SearchIndex;
    use std::sync::Arc;

    async fn state() -> DbState {
        let local = Arc::new(crate::storage::migrated_test_db("navigation").await);
        let index =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        DbState::new(local, index)
    }

    async fn seed(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'Project', 'alpha', '/tmp/nav', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('old', 'p', 914, 'Ancient inference engine', 'closed', 1, 1),
                    ('new', 'p', 915, 'Recent incidental result', 'active', 200, 200);
             INSERT INTO threads(id, project_id, name, status, created_at, updated_at)
             VALUES ('th', 'p', 'stable-name', 'closed', 1, 1);",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn metadata_finds_old_closed_titles_names_numbers_and_paths() {
        let dbs = state().await;
        seed(&dbs.local).await;
        for query in [
            "ancient",
            "inference eng",
            "914",
            "#914",
            "alpha/914",
            "cairn://p/alpha/914",
            "p/alpha/91",
        ] {
            let results = search_navigation_metadata(&dbs, query, None).await.unwrap();
            assert!(
                results.iter().any(|r| r.id == "old"),
                "missing old issue for {query}"
            );
        }
        for query in ["stable name", "stable-na", "alpha/stable"] {
            let results = search_navigation_metadata(&dbs, query, None).await.unwrap();
            assert!(
                results.iter().any(|r| r.id == "th"
                    && r.title == "stable-name"
                    && r.thread_name.as_deref() == Some("stable-name")),
                "missing thread for {query}"
            );
        }
        assert!(search_navigation_metadata(&dbs, "%_", None)
            .await
            .unwrap()
            .is_empty());
        assert!(search_navigation_metadata(&dbs, "", None)
            .await
            .unwrap()
            .is_empty());
        assert!(search_navigation_metadata(&dbs, "a", Some(0))
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            search_navigation_metadata(&dbs, "a", Some(1))
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            search_navigation_metadata(&dbs, "914", Some(1))
                .await
                .unwrap()[0]
                .match_rank,
            3
        );
    }

    #[tokio::test]
    async fn metadata_does_not_match_scheme_and_retains_old_literal_and_stem_hits() {
        let dbs = state().await;
        seed(&dbs.local).await;
        dbs.local
            .execute_script(
                "UPDATE issues SET title = 'Old sailing boats' WHERE id = 'old';
             UPDATE issues SET title = 'Zulu' WHERE id = 'new';
             WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x<100)
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
             SELECT 'noise-'||x,'p',2000+x,'Zulu','active',1000+x,1000+x FROM seq;",
            )
            .await
            .unwrap();
        for query in ["ai", "c", "://"] {
            let rows = search_navigation_metadata(&dbs, query, None).await.unwrap();
            assert!(
                !rows.iter().any(|r| r.id == "new"),
                "scheme match for {query}"
            );
        }
        for query in ["ai", "sailing", "sail", "alpha/914", "cairn://p/alpha/914"] {
            let rows = search_navigation_metadata(&dbs, query, Some(1))
                .await
                .unwrap();
            assert_eq!(rows[0].id, "old", "old closed hit for {query}");
            assert!(
                rows[0].match_rank > 0,
                "trusted title index hit needs positive rank"
            );
        }
    }

    #[tokio::test]
    async fn metadata_exact_numbers_remain_distinct_across_projects() {
        let dbs = state().await;
        seed(&dbs.local).await;
        dbs.local
            .execute_script(
                "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('q','default','Other','beta','/tmp/beta',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
             VALUES ('other','q',914,'Entirely different','closed',1,1);",
            )
            .await
            .unwrap();
        let rows = search_navigation_metadata(&dbs, "914", None).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.match_rank == 3));
        assert_ne!(rows[0].uri, rows[1].uri);
        let rows = search_navigation_metadata(&dbs, "beta/914", None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "other");
    }

    #[tokio::test]
    async fn index_authority_is_applied_before_top_docs_and_empty_means_empty() {
        let dbs = state().await;
        seed(&dbs.local).await;
        dbs.local.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('q', 'default', 'Other', 'other', '/tmp/other', 1, 1);
             INSERT INTO issues(id, project_id, number, title, description, created_at, updated_at)
             VALUES ('unscoped-first', 'q', 1, 'ancient', 'ancient ancient ancient', 200, 200);"
        ).await.unwrap();
        dbs.search_index().apply_pending(&dbs.local).await.unwrap();
        let filter = Some(SearchFilters {
            limit: Some(1),
            ..Default::default()
        });
        assert_eq!(
            dbs.search_index()
                .search("ancient", filter.clone())
                .unwrap()[0]
                .project_id,
            "q",
            "fixture must put an unauthorized candidate before the allowed result"
        );
        assert!(dbs
            .search_index()
            .search_in_projects("ancient", filter.clone(), &[])
            .unwrap()
            .is_empty());
        assert!(dbs
            .search_index()
            .search_in_projects("ancient", filter.clone(), &["absent".into()])
            .unwrap()
            .is_empty());
        assert_eq!(
            dbs.search_index()
                .search_in_projects("ancient", filter, &["p".into()])
                .unwrap()
                .len(),
            1
        );
    }
}
