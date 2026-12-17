use std::collections::HashSet;

use cairn_db::turso::params;

use crate::storage::{DbResult, RowExt};
use cairn_config::slugify_resource_segment;

fn slug_or_trimmed(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    let slug = slugify_resource_segment(trimmed);
    (!slug.is_empty()).then_some(slug)
}

pub fn next_available_segment(base: &str, reserved: &HashSet<String>) -> String {
    let base = slug_or_trimmed(base).unwrap_or_else(|| "resource".to_string());
    if !reserved.contains(&base) {
        return base;
    }

    let mut suffix = 2;
    loop {
        let candidate = format!("{base}-{suffix}");
        if !reserved.contains(&candidate) {
            return candidate;
        }
        suffix += 1;
    }
}

pub fn node_segment_base(
    node_name: Option<&str>,
    snapshot_node_name: Option<&str>,
    recipe_node_id: Option<&str>,
) -> String {
    node_name
        .and_then(slug_or_trimmed)
        .or_else(|| snapshot_node_name.and_then(slug_or_trimmed))
        .or_else(|| recipe_node_id.and_then(slug_or_trimmed))
        .unwrap_or_else(|| "node".to_string())
}

pub fn task_segment_base(
    explicit_task_name: Option<&str>,
    task_description: Option<&str>,
    agent_config_id: Option<&str>,
) -> String {
    explicit_task_name
        .and_then(slug_or_trimmed)
        .or_else(|| task_description.and_then(slug_or_trimmed))
        .or_else(|| agent_config_id.and_then(slug_or_trimmed))
        .unwrap_or_else(|| "task".to_string())
}

#[track_caller]
fn existing_segments<'a, C>(
    conn: &'a C,
    sql: &'a str,
    bind: &'a str,
) -> impl std::future::Future<Output = DbResult<HashSet<String>>> + Send + 'a
where
    C: cairn_db::storage::QueryConn + ?Sized,
{
    let rows = conn.query_rows(sql, params![bind]);
    async move {
        let mut rows = rows.await?;
        let mut reserved = HashSet::new();
        while let Some(row) = rows.next().await? {
            if let Some(segment) = row.opt_text(0)? {
                reserved.insert(segment);
            }
        }
        Ok(reserved)
    }
}

// WHY: no unique index spans `jobs.uri_segment` and `action_runs.uri_segment`,
// so this dedupe holds only inside the caller's insert transaction.
pub async fn allocate_top_level_segment(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    execution_id: &str,
    base_segment: &str,
) -> DbResult<String> {
    let mut reserved = HashSet::new();

    let mut job_rows = conn
        .query(
            "SELECT uri_segment
             FROM jobs
             WHERE issue_id = ?1
               AND execution_id = ?2
               AND parent_job_id IS NULL
               AND uri_segment IS NOT NULL",
            params![issue_id, execution_id],
        )
        .await?;
    while let Some(row) = job_rows.next().await? {
        if let Some(segment) = row.opt_text(0)? {
            reserved.insert(segment);
        }
    }
    drop(job_rows);

    let mut action_rows = conn
        .query(
            "SELECT uri_segment
             FROM action_runs
             WHERE execution_id = ?1
               AND uri_segment IS NOT NULL",
            params![execution_id],
        )
        .await?;
    while let Some(row) = action_rows.next().await? {
        if let Some(segment) = row.opt_text(0)? {
            reserved.insert(segment);
        }
    }
    drop(action_rows);

    Ok(next_available_segment(base_segment, &reserved))
}

pub async fn allocate_child_task_segment(
    conn: &cairn_db::storage::TrackedConnection,
    parent_job_id: &str,
    base_segment: &str,
) -> DbResult<String> {
    let reserved = existing_segments(
        conn,
        "SELECT task.uri_segment
         FROM jobs task
         LEFT JOIN jobs session ON session.id = task.parent_job_id
         WHERE task.uri_segment IS NOT NULL
           AND (
             task.parent_job_id = ?1
             OR (
               session.parent_job_id IS NULL
               AND session.uri_segment = 'thread'
               AND session.thread_id = (SELECT thread_id FROM jobs WHERE id = ?1)
             )
           )",
        parent_job_id,
    )
    .await?;
    Ok(next_available_segment(base_segment, &reserved))
}

pub async fn allocate_project_job_segment(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    base_segment: &str,
) -> DbResult<String> {
    let reserved = existing_segments(
        conn,
        "SELECT uri_segment
         FROM jobs
         WHERE project_id = ?1
           AND issue_id IS NULL
           AND execution_id IS NULL
           AND parent_job_id IS NULL
           AND uri_segment IS NOT NULL",
        project_id,
    )
    .await?;
    Ok(next_available_segment(base_segment, &reserved))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_segment_base_prefers_stored_name_then_snapshot_then_recipe_id() {
        assert_eq!(
            node_segment_base(Some("Builder One"), Some("Snapshot"), Some("recipe-id")),
            "builder-one"
        );
        assert_eq!(
            node_segment_base(None, Some("Snapshot Node"), Some("recipe-id")),
            "snapshot-node"
        );
        assert_eq!(
            node_segment_base(None, None, Some("recipe-id")),
            "recipe-id"
        );
    }

    #[test]
    fn task_segment_base_prefers_explicit_metadata_then_agent() {
        assert_eq!(
            task_segment_base(Some("Explore"), Some("Fallback"), Some("worker")),
            "explore"
        );
        assert_eq!(
            task_segment_base(None, Some("Read the docs"), Some("worker")),
            "read-the-docs"
        );
        assert_eq!(
            task_segment_base(None, None, Some("Build Agent")),
            "build-agent"
        );
    }

    #[test]
    fn empty_resource_slug_falls_back_to_typed_base() {
        assert_eq!(node_segment_base(Some("🧪"), None, None), "node");
    }

    #[tokio::test]
    async fn top_level_segment_dedupes_across_jobs_and_action_runs() {
        use crate::storage::{DbError, LocalDb};

        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("seg.db"))
            .await
            .unwrap();

        let (seg, seg2) = db
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                         VALUES ('p', 'w', 'N', 'K', '/tmp', 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO issues (id, project_id, number, title, description, status, progress, attention, priority, created_at, updated_at)
                         VALUES ('i', 'p', 1, 't', '', 'active', 'active', 'none', 0, 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                         VALUES ('e', 'default', 'i', 'p', 'running', 1, 1)",
                        (),
                    )
                    .await?;

                    conn.execute(
                        "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
                         VALUES ('j', 'e', 'i', 'p', 'pending', 'pr', 'pr', 1, 1)",
                        (),
                    )
                    .await?;

                    let seg = allocate_top_level_segment(conn, "i", "e", "pr").await?;

                    conn.execute(
                        "INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, project_id, status, created_at, uri_segment)
                         VALUES ('ar', 'e', 'pr-1', 'builtin:pr', 'p', 'pending', 1, ?1)",
                        params![seg.as_str()],
                    )
                    .await?;
                    let seg2 = allocate_top_level_segment(conn, "i", "e", "pr").await?;

                    Ok::<_, DbError>((seg, seg2))
                })
            })
            .await
            .unwrap();

        assert_eq!(seg, "pr-2");
        assert_eq!(seg2, "pr-3");
    }

    #[tokio::test]
    async fn a_thread_task_segment_is_unique_across_every_session_of_the_thread() {
        use crate::storage::{DbError, LocalDb};

        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("thread-seg.db"))
            .await
            .unwrap();

        let (across_sessions, under_a_node) = db
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                         VALUES ('p', 'w', 'N', 'K', '/tmp', 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
                         VALUES ('th', 'p', 'general', 'active', 'none', 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO jobs (id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
                         VALUES ('s1', 'th', 'p', 'complete', 'thread', 'Thread', 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO jobs (id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
                         VALUES ('s2', 'th', 'p', 'idle', 'thread', 'Thread', 2, 2)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO jobs (id, parent_job_id, project_id, status, uri_segment, node_name, created_at, updated_at)
                         VALUES ('t1', 's1', 'p', 'complete', 'survey', 'Explore', 3, 3)",
                        (),
                    )
                    .await?;

                    let across_sessions = allocate_child_task_segment(conn, "s2", "survey").await?;

                    conn.execute(
                        "INSERT INTO jobs (id, project_id, status, uri_segment, node_name, created_at, updated_at)
                         VALUES ('node', 'p', 'running', 'builder', 'Builder', 4, 4)",
                        (),
                    )
                    .await?;
                    let under_a_node = allocate_child_task_segment(conn, "node", "survey").await?;

                    Ok::<_, DbError>((across_sessions, under_a_node))
                })
            })
            .await
            .unwrap();

        assert_eq!(
            across_sessions, "survey-2",
            "a second session must not reissue a segment the thread's address already resolves"
        );
        assert_eq!(
            under_a_node, "survey",
            "an issue node's task namespace is its own parent job, and stays that way"
        );
    }
}
