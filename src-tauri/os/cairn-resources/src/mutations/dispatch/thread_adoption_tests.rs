use serde_json::{json, Value};

use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::ChangeMode;
use cairn_core::internal::execution::gates::sweep::testing::{count, env, Env};

const ALPHA: &str = "run-alpha";

async fn adoption_env(name: &str) -> Env {
    let env = env(name).await;
    add_thread(&env, "ta", "alpha").await;
    add_thread(&env, "tb", "beta").await;
    thread_run(&env, ALPHA, Some("ta"), None).await;
    env
}

async fn file_as(
    env: &Env,
    run: Option<&str>,
    number: i32,
    payload: Value,
) -> Result<String, String> {
    write(
        env,
        run,
        &format!("cairn://p/prj/{number}/executions"),
        ChangeMode::Append,
        payload,
    )
    .await
}

async fn preview_as(env: &Env, run: Option<&str>, number: i32, payload: Value) -> String {
    let item = ChangeItem {
        target: format!("cairn://p/prj/{number}/executions"),
        mode: ChangeMode::Append,
        payload: Some(payload),
    };
    crate::mutations::dispatch_resource_change(&env.orch, &request(run), 0, &item, true)
        .await
        .map(|change| change.summary)
        .unwrap_or_else(|failure| panic!("preview refused: {}", failure.error))
}

async fn parents(env: &Env, number: i32) -> (Option<String>, Option<String>, Option<String>) {
    env.db
        .query_one(
            "SELECT parent_issue_id, parent_thread_id, parent_job_id FROM issues WHERE number = ?1",
            (number,),
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?))
            },
        )
        .await
        .unwrap()
}

async fn executions_of(env: &Env, number: i32) -> i64 {
    count(
        env,
        &format!(
            "SELECT COUNT(*) FROM executions e JOIN issues i ON i.id = e.issue_id \
             WHERE i.number = {number}"
        ),
    )
    .await
}

fn build() -> Value {
    json!({"addons": [], "review": false})
}

#[tokio::test]
async fn only_a_same_project_thread_adopts_and_only_what_hangs_from_nothing() {
    let env = adoption_env("adopt-controls.db").await;
    for number in [210, 211, 213] {
        add_issue(&env, number, None).await;
    }
    add_issue(&env, 212, Some("tb")).await;
    env.db
        .execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('q', 'default', 'Other', 'other', '/tmp/other', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES('tq', 'q', 'alpha', 1, 1);
             INSERT INTO jobs(id, project_id, node_name, status, thread_id, uri_segment,
                              created_at, updated_at)
               VALUES('job-foreign', 'q', 'session', 'running', 'tq', 'thread', 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES('run-foreign', 'q', 'job-foreign', 'live', 1, 1);",
        )
        .await
        .unwrap();

    file_as(&env, None, 210, build()).await.unwrap();
    assert_eq!(parents(&env, 210).await, (None, None, None), "operator");

    file_as(&env, Some("run-coord"), 211, build())
        .await
        .unwrap();
    assert_eq!(parents(&env, 211).await, (None, None, None), "issue worker");

    file_as(&env, Some("run-foreign"), 213, build())
        .await
        .unwrap();
    assert_eq!(
        parents(&env, 213).await,
        (None, None, None),
        "a foreign project's same-named thread"
    );

    file_as(&env, Some(ALPHA), 212, build()).await.unwrap();
    assert_eq!(parents(&env, 212).await.1.as_deref(), Some("tb"));

    file_as(&env, Some(ALPHA), 2, build()).await.unwrap();
    assert_eq!(
        parents(&env, 2).await,
        (Some("ip".to_string()), None, Some("coord".to_string()))
    );
}

#[tokio::test]
async fn adoption_keeps_the_creator_provenance() {
    let env = adoption_env("adopt-provenance.db").await;
    add_issue(&env, 210, None).await;
    env.db
        .execute(
            "UPDATE issues SET parent_job_id = 'coord' WHERE number = 210",
            (),
        )
        .await
        .unwrap();
    file_as(&env, Some(ALPHA), 210, build()).await.unwrap();
    assert_eq!(
        parents(&env, 210).await,
        (None, Some("ta".to_string()), Some("coord".to_string()))
    );
}

#[tokio::test]
async fn a_preview_or_a_refused_filing_adopts_nothing() {
    let env = adoption_env("adopt-preview.db").await;
    add_issue(&env, 210, None).await;

    let preview = preview_as(&env, Some(ALPHA), 210, build()).await;
    assert!(
        preview.contains("Would adopt prj/210 under thread alpha first: it has no parent."),
        "room to spare, so nothing would hold it: {preview}"
    );

    let unknown = file_as(&env, Some(ALPHA), 210, json!({"agent": "no-such-agent"}))
        .await
        .unwrap_err();
    assert!(!unknown.contains("adopted"), "{unknown}");
    let malformed = file_as(
        &env,
        Some(ALPHA),
        210,
        json!({"addons": [], "review": false, "lifecycle": "sideways"}),
    )
    .await
    .unwrap_err();
    assert!(malformed.contains("payload.lifecycle"), "{malformed}");
    let undeclared = file_as(
        &env,
        Some(ALPHA),
        210,
        json!({"addons": [], "review": false, "branch": "base"}),
    )
    .await
    .unwrap_err();
    assert!(!undeclared.contains("adopted"), "{undeclared}");

    assert_eq!(parents(&env, 210).await, (None, None, None));
    assert_eq!(executions_of(&env, 210).await, 0);
}

#[tokio::test]
async fn a_start_refused_after_adoption_keeps_the_parent_and_says_so() {
    let env = adoption_env("adopt-then-refused.db").await;
    add_issue(&env, 210, None).await;
    file_as(
        &env,
        Some(ALPHA),
        210,
        json!({"addons": [], "review": false,
               "after": [{"fact": "issue_resolution", "issue": "cairn://p/prj/210", "resolution": "merged"}]}),
    )
    .await
    .unwrap_err();
    assert_eq!(parents(&env, 210).await.1.as_deref(), Some("ta"));
    assert_eq!(executions_of(&env, 210).await, 0);

    file_as(&env, Some(ALPHA), 210, build()).await.unwrap();
    assert_eq!(executions_of(&env, 210).await, 1);
}

pub(crate) async fn add_thread(env: &Env, id: &str, name: &str) {
    env.db
        .execute(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES(?1,'p',?2,1,1)",
            (id, name),
        )
        .await
        .unwrap();
}

pub(crate) async fn add_issue(env: &Env, number: i32, thread: Option<&str>) {
    env.db.execute("INSERT INTO issues(id,project_id,number,title,status,progress,attention,parent_thread_id,created_at,updated_at) VALUES(?1,'p',?2,?3,'backlog','backlog','none',?4,1,1)", cairn_db::turso::params![format!("si{number}"),number,format!("Issue {number}"),thread]).await.unwrap();
}

pub(crate) async fn thread_run(env: &Env, run: &str, thread: Option<&str>, parent: Option<&str>) {
    let job = format!("job-{run}");
    env.db.execute("INSERT INTO jobs(id,project_id,node_name,status,thread_id,parent_job_id,uri_segment,created_at,updated_at) VALUES(?1,'p','session','running',?2,?3,?4,1,1)",cairn_db::turso::params![job.as_str(),thread,parent,if parent.is_some(){"task-1"}else{"thread"}]).await.unwrap();
    env.db.execute("INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at) VALUES(?1,'p',?2,'live',1,1)",(run,job.as_str())).await.unwrap();
}

pub(crate) fn request(
    run: Option<&str>,
) -> cairn_core::internal::callback::types::McpCallbackRequest {
    cairn_core::internal::callback::types::McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        cwd: "/".into(),
        run_id: run.map(str::to_string),
        tool: "write".into(),
        payload: Value::Null,
        tool_use_id: None,
        thread_id: None,
        origin: None,
    }
}

async fn write(
    env: &Env,
    run: Option<&str>,
    target: &str,
    mode: ChangeMode,
    payload: Value,
) -> Result<String, String> {
    let item = ChangeItem {
        target: target.into(),
        mode,
        payload: Some(payload),
    };
    crate::mutations::dispatch_resource_change(&env.orch, &request(run), 0, &item, false)
        .await
        .map(|change| change.summary)
        .map_err(|failure| failure.error)
}
