//! Each Record kind's read issues the key steps `cairn_db::storage::address_lookup`
//! declares for it, so a handler cannot carry its own resolution statement past
//! the gate that explains the declared ones.

use std::sync::Arc;

use cairn_core::internal::db::DbState;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::internal::services::testing::TestServicesBuilder;
use cairn_core::internal::storage::{LocalDb, SearchIndex};
use cairn_db::storage::address_lookup::{lookup, record_steps, Lookup};
use cairn_uri::ResourceKind;

async fn seeded() -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
        .await
        .unwrap();
    local
        .execute_script(
            r#"INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
               INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                 VALUES('p','w','P','proj','/nonexistent',1,1);
               INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
                 VALUES('i','p',7,'I','active','active','none',1,1);
               INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
                 VALUES('e','r','i','p','complete',1,1);
               INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at)
                 VALUES('j','e','i','p','complete','builder','builder',1,1);
               INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
                 VALUES('r1','p','j','s1','exited',10,10);
               INSERT INTO comments(id,issue_id,content,source,created_at,seq)
                 VALUES('c1','i','hello','user',1,1);
               INSERT INTO prompts(id,run_id,job_id,questions,created_at,uri_segment,background)
                 VALUES('q1','r1','j','[{"question":"Go?"}]',5,'q-1',0);
               INSERT INTO permission_requests(id,run_id,tool_use_id,tool_name,tool_input,status,created_at,job_id,uri_segment)
                 VALUES('pr1','r1','tu','Bash','{}','pending',5,'j','perm-1');"#,
        )
        .await
        .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        Arc::new(crate::ResourcesHost),
    )
    .build()
}

fn request() -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
    }
}

#[tokio::test]
async fn record_reads_issue_their_declared_key_steps() {
    let orch = seeded().await;
    let cases = [
        (ResourceKind::Issue, "cairn://p/proj/7"),
        (ResourceKind::IssueComment, "cairn://p/proj/7/comments/1"),
        (ResourceKind::Node, "cairn://p/proj/7/1/builder"),
        (
            ResourceKind::NodePermission,
            "cairn://p/proj/7/1/builder/permissions/perm-1",
        ),
        (
            ResourceKind::NodeQuestion,
            "cairn://p/proj/7/1/builder/questions/q-1",
        ),
    ];
    let mut failures = Vec::new();
    for (kind, uri) in cases {
        let Lookup::Record(steps) = lookup(kind) else {
            panic!("{kind:?} is not a Record kind");
        };
        let (rendered, issued) =
            record_steps(crate::read::produce_cairn_resource(&orch, &request(), uri)).await;
        let missing: Vec<&str> = steps
            .iter()
            .map(|step| step.name)
            .filter(|name| !issued.contains(name))
            .collect();
        if !missing.is_empty() {
            failures.push(format!(
                "{kind:?} ({uri}) did not fetch {missing:?}; fetched {issued:?}\n{}",
                rendered.content
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));

    // The worklist: Record kinds whose production read this test does not
    // yet prove is wired to its declared steps.
    let covered: Vec<ResourceKind> = cases.iter().map(|(kind, _)| *kind).collect();
    let uncovered: Vec<String> = ResourceKind::ALL
        .iter()
        .filter(|kind| matches!(lookup(**kind), Lookup::Record(_)) && !covered.contains(kind))
        .map(|kind| format!("{kind:?}"))
        .collect();
    println!(
        "address wiring: {} Record kinds not yet covered: {}",
        uncovered.len(),
        uncovered.join(", ")
    );
}
