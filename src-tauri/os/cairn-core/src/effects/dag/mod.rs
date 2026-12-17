use crate::models::{
    AgentGitConfig, AgentNodeConfig, BranchMode, DelegatedOutputContract, DelegatedStatus,
    DelegatedWorkPacket, NodePosition, RecipeNode, RecipeNodeType,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::path::PathBuf;

mod delegation;

use delegation::*;

#[cfg(test)]
mod tests {
    use super::*;

    // ---- reparent_delegated_jobs disambiguation -------------------------------

    async fn migrated_db() -> LocalDb {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.keep().join("dag-reparent-test.db"))
            .await
            .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                     VALUES ('proj', 'default', 'Proj', 'proj', '/tmp/proj', 0, 0)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        db
    }

    async fn insert_job(
        db: &LocalDb,
        id: &str,
        recipe_node_id: Option<&str>,
        parent_job_id: Option<&str>,
        uri_segment: Option<&str>,
    ) {
        let id = id.to_string();
        let recipe_node_id = recipe_node_id.map(str::to_string);
        let parent_job_id = parent_job_id.map(str::to_string);
        let uri_segment = uri_segment.map(str::to_string);
        db.write(move |conn| {
            let id = id.clone();
            let recipe_node_id = recipe_node_id.clone();
            let parent_job_id = parent_job_id.clone();
            let uri_segment = uri_segment.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO jobs(id, status, project_id, created_at, updated_at, \
                     recipe_node_id, parent_job_id, uri_segment, branch, base_branch) \
                     VALUES (?1, 'pending', 'proj', 0, 0, ?2, ?3, ?4, ?5, 'main')",
                    params![
                        id.as_str(),
                        recipe_node_id.as_deref(),
                        parent_job_id.as_deref(),
                        uri_segment.as_deref(),
                        format!("agent/{id}")
                    ],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn job_row(db: &LocalDb, id: &str) -> (Option<String>, Option<String>) {
        let id = id.to_string();
        db.read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT uri_segment, parent_job_id FROM jobs WHERE id = ?1",
                        (id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                Ok((row.opt_text(0)?, row.opt_text(1)?))
            })
        })
        .await
        .unwrap()
    }

    fn packet(
        id: &str,
        parent: &str,
        node_id: &str,
        title: &str,
        task_index: i32,
    ) -> DelegatedWorkPacket {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "parentJobId": parent,
            "origin": "task_tool",
            "title": title,
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "materialized",
            "materializedNodeIds": [node_id],
            "taskIndex": task_index,
            "createdAt": 0
        }))
        .unwrap()
    }

    /// A batch whose task titles collide with an existing child of the same node
    /// must disambiguate with -N suffixes (not violate the unique index) and
    /// re-parent every job (no top-level sibling leakage). This is the exact
    /// failure that sank the first attempt.
    #[tokio::test]
    async fn reparent_disambiguates_against_existing_children() {
        let db = migrated_db().await;
        insert_job(&db, "parent", None, None, Some("builder")).await;
        insert_job(&db, "existing", None, Some("parent"), Some("explore")).await;
        // New jobs start top-level with stale colliding segments.
        insert_job(&db, "new-1", Some("node-1"), None, Some("explore")).await;
        insert_job(&db, "new-2", Some("node-2"), None, Some("explore")).await;

        let packets = vec![
            packet("pkt-1", "parent", "node-1", "Explore", 0),
            packet("pkt-2", "parent", "node-2", "Explore", 1),
        ];
        let ordered = vec![
            ("new-1".to_string(), Some("node-1".to_string())),
            ("new-2".to_string(), Some("node-2".to_string())),
        ];
        reparent_delegated_jobs(&db, ordered, packets)
            .await
            .unwrap();

        let (seg1, parent1) = job_row(&db, "new-1").await;
        let (seg2, parent2) = job_row(&db, "new-2").await;
        assert_eq!(parent1.as_deref(), Some("parent"));
        assert_eq!(parent2.as_deref(), Some("parent"));
        let mut segs = vec![seg1.unwrap(), seg2.unwrap()];
        segs.sort();
        assert_eq!(segs, vec!["explore-2".to_string(), "explore-3".to_string()]);
    }

    /// Two jobs in the same batch with identical titles must disambiguate against
    /// each other via the per-parent reserved set.
    #[tokio::test]
    async fn reparent_disambiguates_within_batch() {
        let db = migrated_db().await;
        insert_job(&db, "parent", None, None, Some("builder")).await;
        insert_job(&db, "a", Some("node-a"), None, Some("explore")).await;
        insert_job(&db, "b", Some("node-b"), None, Some("explore")).await;

        let packets = vec![
            packet("pkt-a", "parent", "node-a", "Explore", 0),
            packet("pkt-b", "parent", "node-b", "Explore", 1),
        ];
        let ordered = vec![
            ("a".to_string(), Some("node-a".to_string())),
            ("b".to_string(), Some("node-b".to_string())),
        ];
        reparent_delegated_jobs(&db, ordered, packets)
            .await
            .unwrap();

        let (seg_a, _) = job_row(&db, "a").await;
        let (seg_b, _) = job_row(&db, "b").await;
        let mut segs = vec![seg_a.unwrap(), seg_b.unwrap()];
        segs.sort();
        assert_eq!(segs, vec!["explore".to_string(), "explore-2".to_string()]);
    }

    async fn job_link(db: &LocalDb, id: &str) -> (Option<String>, Option<i64>) {
        let id = id.to_string();
        db.read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT parent_tool_use_id, task_index FROM jobs WHERE id = ?1",
                        (id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                Ok((row.opt_text(0)?, row.opt_i64(1)?))
            })
        })
        .await
        .unwrap()
    }

    fn packet_with_tool_use(
        id: &str,
        parent: &str,
        node_id: &str,
        title: &str,
        task_index: i32,
        parent_tool_use_id: &str,
    ) -> DelegatedWorkPacket {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "parentJobId": parent,
            "parentToolUseId": parent_tool_use_id,
            "origin": "task_tool",
            "title": title,
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "materialized",
            "materializedNodeIds": [node_id],
            "taskIndex": task_index,
            "createdAt": 0
        }))
        .unwrap()
    }

    /// Child jobs spawned by one change→tasks call must carry the originating
    /// tool-use id (shared across the batch) and their task_index, so the
    /// transcript can locate them via `list_child_jobs` ordered by task_index.
    /// Without the parent_tool_use_id write the column stays NULL and the live
    /// task windows can never resolve — the core CAIRN-1149 linking fix.
    #[tokio::test]
    async fn reparent_links_children_by_parent_tool_use_id() {
        let db = migrated_db().await;
        insert_job(&db, "parent", None, None, Some("builder")).await;
        insert_job(&db, "child-0", Some("node-0"), None, Some("explore")).await;
        insert_job(&db, "child-1", Some("node-1"), None, Some("build")).await;

        let packets = vec![
            packet_with_tool_use("pkt-0", "parent", "node-0", "Explore", 0, "toolu_change_1"),
            packet_with_tool_use("pkt-1", "parent", "node-1", "Build", 1, "toolu_change_1"),
        ];
        let ordered = vec![
            ("child-0".to_string(), Some("node-0".to_string())),
            ("child-1".to_string(), Some("node-1".to_string())),
        ];
        reparent_delegated_jobs(&db, ordered, packets)
            .await
            .unwrap();

        let (tool_use_0, idx_0) = job_link(&db, "child-0").await;
        let (tool_use_1, idx_1) = job_link(&db, "child-1").await;
        assert_eq!(tool_use_0.as_deref(), Some("toolu_change_1"));
        assert_eq!(tool_use_1.as_deref(), Some("toolu_change_1"));
        assert_eq!(idx_0, Some(0));
        assert_eq!(idx_1, Some(1));
    }
}
