use cairn_core_base::db::DbState;
use cairn_db::turso::params;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NavigationPassage {
    pub event_id: String,
}

pub async fn resolve_navigation_passage(
    dbs: &DbState,
    uri: &str,
    project_id: Option<&str>,
) -> Result<Option<NavigationPassage>, String> {
    use cairn_uri::{parse_uri, CairnResource};
    let parsed = parse_uri(uri).ok_or_else(|| "Invalid canonical passage URI".to_string())?;
    let parsed = cairn_uri::delegate_thread_descendant(parsed)?;
    let (project, number, exec_seq, node, task, turn, event) = match parsed {
        CairnResource::NodeChatTurn {
            project,
            number,
            exec_seq,
            node_id,
            turn_seq,
        } => (
            project,
            number,
            exec_seq,
            node_id,
            None,
            Some(turn_seq),
            None,
        ),
        CairnResource::TaskChatTurn {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            turn_seq,
        } => (
            project,
            number,
            exec_seq,
            node_id,
            Some(task_name),
            Some(turn_seq),
            None,
        ),
        CairnResource::NodeChatEvent {
            project,
            number,
            exec_seq,
            node_id,
            run_seq,
            event_seq,
        } => (
            project,
            number,
            exec_seq,
            node_id,
            None,
            None,
            Some((run_seq, event_seq)),
        ),
        CairnResource::TaskChatEvent {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            run_seq,
            event_seq,
        } => (
            project,
            number,
            exec_seq,
            node_id,
            Some(task_name),
            None,
            Some((run_seq, event_seq)),
        ),
        _ => return Err("URI does not address a supported transcript passage".into()),
    };
    let db = &dbs.local;
    let projects = cairn_core_base::navigation::project_authority(db)
        .await
        .map_err(|e| e.to_string())?;
    let projects = serde_json::to_string(&projects).map_err(|e| e.to_string())?;
    let found = db
        .query_text(
            "SELECT id FROM projects WHERE lower(key) = lower(?1)
             AND id IN (SELECT value FROM json_each(?2)) AND (?3 IS NULL OR id = ?3) LIMIT 1",
            params![project.as_str(), projects.as_str(), project_id],
        )
        .await
        .map_err(|e| e.to_string())?;
    if found.is_none() {
        return Ok(None);
    }
    let job = cairn_core_base::jobs::queries::job_id_for_node_coordinate(
        db,
        &project,
        number,
        exec_seq,
        &node,
        task.as_deref(),
    )
    .await
    .map_err(|e| e.to_string())?;
    let Some(job) = job else {
        return Ok(None);
    };
    crate::navigation_passage_event_id(db, &job, turn, event)
        .await
        .map(|id| id.map(|event_id| NavigationPassage { event_id }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;

    async fn state() -> DbState {
        let local = Arc::new(cairn_core_base::storage::migrated_test_db("navigation").await);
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
    async fn passage_resolves_exact_turn_and_run_event_and_refuses_unknown_authority() {
        let dbs = state().await;
        seed(&dbs.local).await;
        dbs.local.execute_script(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('e', 'r', 'old', 'p', 'running', 1, 1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('j', 'e', 'old', 'p', 'Builder', 'builder', 'running', 1, 1);
             INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('task', 'e', 'j', 'old', 'p', 'Survey', 'survey', 'running', 1, 1);
             INSERT INTO runs(id, job_id, issue_id, project_id, session_id, created_at, updated_at)
             VALUES ('r1', 'j', 'old', 'p', 's1', 1, 1),
                    ('r2', 'j', 'old', 'p', 's2', 2, 2),
                    ('rt', 'task', 'old', 'p', 'st', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
             VALUES ('t1', 's1', 'r1', 'j', 1, 'complete', 'initial', 1, 1),
                    ('t2', 's2', 'r2', 'j', 1, 'complete', 'initial', 2, 2),
                    ('tt', 'st', 'rt', 'task', 1, 'complete', 'initial', 1, 1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('event-first', 'r1', 's1', 3, 1, 'user', '{}', 1, 't1'),
                    ('event-second-session', 'r2', 's2', 7, 2, 'assistant', '{}', 2, 't2'),
                    ('event-task', 'rt', 'st', 2, 1, 'assistant', '{}', 1, 'tt');"
        ).await.unwrap();
        let turn = "cairn://p/alpha/914/1/builder/chat/turn/1";
        assert_eq!(
            resolve_navigation_passage(&dbs, turn, None)
                .await
                .unwrap()
                .unwrap()
                .event_id,
            "event-first"
        );
        assert_eq!(
            resolve_navigation_passage(&dbs, "cairn://p/alpha/914/1/builder/chat/2/7", Some("p"))
                .await
                .unwrap()
                .unwrap()
                .event_id,
            "event-second-session"
        );
        let task_turn = "cairn://p/alpha/914/1/builder/task/survey/chat/turn/1";
        assert_eq!(
            resolve_navigation_passage(&dbs, task_turn, None)
                .await
                .unwrap()
                .unwrap()
                .event_id,
            "event-task"
        );
        assert!(resolve_navigation_passage(&dbs, turn, Some("missing"))
            .await
            .unwrap()
            .is_none());
        assert!(resolve_navigation_passage(
            &dbs,
            "cairn://p/alpha/914/1/builder/chat/turn/99",
            None
        )
        .await
        .unwrap()
        .is_none());
        assert_eq!(
            resolve_navigation_passage(&dbs, "cairn://p/alpha/914/1/builder/chat/turn/2", None)
                .await
                .unwrap()
                .unwrap()
                .event_id,
            "event-second-session"
        );
        dbs.local.execute_script(
            "INSERT INTO runs(id, job_id, issue_id, project_id, session_id, created_at, updated_at)
             VALUES ('rt2', 'task', 'old', 'p', 'st2', 2, 2);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
             VALUES ('tt2', 'st2', 'rt2', 'task', 1, 'complete', 'initial', 2, 2);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('event-task-resumed', 'rt2', 'st2', 1, 2, 'assistant', '{}', 2, 'tt2');"
        ).await.unwrap();
        for (number, event) in [(1, "event-task"), (2, "event-task-resumed")] {
            let uri = format!("cairn://p/alpha/914/1/builder/task/survey/chat/turn/{number}");
            assert_eq!(
                resolve_navigation_passage(&dbs, &uri, None)
                    .await
                    .unwrap()
                    .unwrap()
                    .event_id,
                event
            );
        }
        assert_eq!(
            resolve_navigation_passage(
                &dbs,
                "cairn://p/alpha/914/1/builder/task/survey/chat/1/2",
                None
            )
            .await
            .unwrap()
            .unwrap()
            .event_id,
            "event-task"
        );
    }

    #[tokio::test]
    async fn workflow_child_root_tasks_resolve_turn_and_run_passages() {
        let dbs = state().await;
        seed(&dbs.local).await;
        dbs.local.execute_script(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('e', 'r', 'old', 'p', 'running', 1, 1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('launcher', 'e', 'old', 'p', 'Launcher', 'launcher', 'running', 1, 1);
             INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, agent_config_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('workflow', 'e', 'launcher', 'old', 'p', 'workflow', 'Workflow', 'subflow', 'running', 1, 1),
                    ('task', 'e', 'workflow', 'old', 'p', NULL, 'Survey', 'survey', 'running', 1, 1);
             INSERT INTO runs(id, job_id, issue_id, project_id, session_id, created_at, updated_at)
             VALUES ('rt', 'task', 'old', 'p', 'st', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
             VALUES ('tt', 'st', 'rt', 'task', 1, 'complete', 'initial', 1, 1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('workflow-task-event', 'rt', 'st', 2, 1, 'assistant', '{}', 1, 'tt');"
        ).await.unwrap();
        for suffix in ["turn/1", "1/2"] {
            let uri = format!("cairn://p/alpha/914/1/subflow/task/survey/chat/{suffix}");
            assert_eq!(
                resolve_navigation_passage(&dbs, &uri, Some("p"))
                    .await
                    .unwrap()
                    .unwrap()
                    .event_id,
                "workflow-task-event"
            );
        }
    }
}
