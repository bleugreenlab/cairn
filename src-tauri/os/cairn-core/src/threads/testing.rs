use std::sync::Arc;

use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params::{IntoParams, Params};
use cairn_db::turso::Row;

use super::db_store::ThreadStore;
use super::namespace::{transact, Statement};

pub struct ThreadFixture {
    pub project_id: &'static str,
    pub thread_id: &'static str,
    pub session_job_id: &'static str,
    pub task_job_id: &'static str,
    pub child_issue_job_id: &'static str,
}

pub async fn seed_thread_session(db: &LocalDb) -> ThreadFixture {
    let fixture = ThreadFixture {
        project_id: "thread-project",
        thread_id: "thread-id",
        session_job_id: "thread-session-job",
        task_job_id: "thread-task-job",
        child_issue_job_id: "thread-child-issue-job",
    };
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('thread-workspace','Thread Workspace',1,1)",
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('thread-project','thread-workspace','Thread Project','thread-project','/tmp/thread-project',1,1)",
        "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at) VALUES ('thread-id','thread-project','design','active','none',1,1)",
        "INSERT INTO thread_intent (thread_id, id) VALUES ('thread-id', 1)",
        "INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment) VALUES ('thread-session-job','thread-id','thread-project','Thread','thread','running',1,1,'thread')",
        "INSERT INTO executions (id, recipe_id, project_id, status, started_at) VALUES ('thread-host-execution','host-thread-session-job','thread-project','running',1)",
        "UPDATE jobs SET execution_id='thread-host-execution' WHERE id='thread-session-job'",
        "INSERT INTO jobs (id, parent_job_id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment) VALUES ('thread-task-job','thread-session-job','thread-id','thread-project','Task','build','running',1,1,'task')",
        "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at) VALUES ('thread-child-issue','thread-project',7,'Child issue','active','thread-id',1,1)",
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('thread-child-execution','recipe','thread-child-issue','thread-project','running',1,1)",
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment) VALUES ('thread-child-issue-job','thread-child-execution','thread-child-issue','thread-project','Builder','build','running',1,1,'builder')",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    fixture
}

pub async fn seed_record(db: &Arc<LocalDb>, thread_id: &str) -> ThreadStore {
    db.execute_script(format!(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         SELECT 'record-project', 'default', 'Records', 'records', '/tmp/records', 1, 1
          WHERE NOT EXISTS (SELECT 1 FROM threads WHERE id = '{thread_id}')
            AND NOT EXISTS (SELECT 1 FROM projects WHERE id = 'record-project');
         INSERT INTO threads(id, project_id, name, created_at, updated_at)
         SELECT '{thread_id}', 'record-project', '{thread_id}', 1, 1
          WHERE NOT EXISTS (SELECT 1 FROM threads WHERE id = '{thread_id}');
         INSERT INTO thread_intent(thread_id, id)
         SELECT '{thread_id}', 1
          WHERE NOT EXISTS (SELECT 1 FROM thread_intent WHERE thread_id = '{thread_id}');"
    ))
    .await
    .unwrap();
    ThreadStore::open(db, thread_id).await.unwrap()
}

impl ThreadStore {
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> DbResult<u64> {
        let params = match params.into_params()? {
            Params::None => Vec::new(),
            Params::Positional(values) => values,
            Params::Named(_) => return Err(DbError::internal("named parameters")),
        };
        self.run(vec![Statement::parse(sql, params)?]).await
    }

    pub async fn execute_script(&self, sql: impl AsRef<str>) -> DbResult<()> {
        self.run(Statement::parse_script(sql.as_ref())?)
            .await
            .map(drop)
    }

    async fn run(&self, statements: Vec<Statement>) -> DbResult<u64> {
        let ddl = statements
            .iter()
            .filter(|statement| statement.is_schema_change())
            .count();
        let batch = Arc::new((self.thread_id.clone(), statements));
        transact(&self.db, &self.thread_id, ddl, move |conn| {
            let batch = batch.clone();
            Box::pin(async move {
                let mut changed = 0;
                for statement in &batch.1 {
                    changed += statement.execute(conn, &batch.0).await?.changed;
                }
                Ok(changed)
            })
        })
        .await
    }

    pub async fn query_opt<T: Send + 'static>(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
        map: impl Fn(&Row) -> DbResult<T> + Send + Sync + 'static,
    ) -> DbResult<Option<T>> {
        Ok(self.query_all(sql, params, map).await?.into_iter().next())
    }

    pub async fn query_one<T: Send + 'static>(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
        map: impl Fn(&Row) -> DbResult<T> + Send + Sync + 'static,
    ) -> DbResult<T> {
        self.query_opt(sql, params, map)
            .await?
            .ok_or_else(|| DbError::internal("the query returned no row"))
    }

    pub async fn query_opt_text(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
    ) -> DbResult<Option<String>> {
        Ok(self
            .query_opt(sql, params, |row| row.opt_text(0))
            .await?
            .flatten())
    }

    pub async fn query_opt_i64(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
    ) -> DbResult<Option<i64>> {
        Ok(self
            .query_opt(sql, params, |row| row.opt_i64(0))
            .await?
            .flatten())
    }
}
