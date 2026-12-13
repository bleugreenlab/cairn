//! Each Record kind's read issues the key steps `cairn_db::storage::address_lookup`
//! declares for it, so a handler cannot carry its own resolution statement past
//! the gate that explains the declared ones.

use std::sync::Arc;

use cairn_core::internal::db::DbState;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::internal::services::testing::TestServicesBuilder;
use cairn_core::internal::storage::{LocalDb, SearchIndex};
use cairn_db::lineage::{THREAD_CHILD_BY_NAME, THREAD_TOP_LEVEL_ALIAS, THREAD_TOP_LEVEL_BY_NAME};
use cairn_db::storage::address_lookup::{
    lookup, record_steps, KeyStep, Lookup, PROJECT_BY_KEY, QUESTION_BY_SEGMENT,
    THREAD_SERVICE_BY_VERSION, THREAD_SERVICE_HEAD, THREAD_SESSION_JOB,
};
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
                 VALUES('pr1','r1','tu','Bash','{}','pending',5,'j','perm-1');
               INSERT INTO threads(id,project_id,name,jurisdiction,created_at,updated_at)
                 VALUES('th','p','harness','test',1,1);
               INSERT INTO threads(id,project_id,name,parent_thread_id,jurisdiction,created_at,updated_at)
                 VALUES('thc','p','refusals','th','test',1,1);
               INSERT INTO thread_address_aliases(project_id,parent_thread_id,name,thread_id,kind,created_at)
                 VALUES('p',NULL,'formerly','th','renamed',1);
               INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,node_name,created_at,updated_at)
                 VALUES('tj','th','p','idle','thread','thread',1,1);
               INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
                 VALUES('tr','p','tj','ts','exited',10,10);
               INSERT INTO prompts(id,run_id,job_id,questions,created_at,uri_segment,background)
                 VALUES('tq','tr','tj','[{"question":"Stay?"}]',5,'q-1',0);
               INSERT INTO thread_services(id,project_id,thread_id,name,version,data,source_hash,created_at)
                 VALUES('tsv1','p','th','tutor',1,'{"v":1}','hash1',1),
                       ('tsv2','p','th','tutor',2,'{"v":2}','hash2',2);"#,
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

/// The steps a read of `kind` must issue. A record kind issues its whole chain.
/// A thread kind issues the project, then `path`: the resolver steps its home
/// takes (a live row, or a miss on it then the alias, per segment) and the
/// steps after the home this address takes, each one the kind declares.
fn expected_steps(kind: ResourceKind, path: &[&'static KeyStep]) -> Vec<&'static str> {
    let lookup = lookup(kind);
    let steps: Vec<&'static KeyStep> = match lookup {
        Lookup::Record(steps) => steps.to_vec(),
        Lookup::Thread { .. } => {
            let declared = lookup.statements();
            for step in path {
                assert!(
                    declared.iter().any(|d| d.name == step.name),
                    "{kind:?} does not declare {}",
                    step.name
                );
            }
            std::iter::once(&PROJECT_BY_KEY)
                .chain(path.iter().copied())
                .collect()
        }
        other => panic!("{kind:?} is not a Record or Thread kind: {other:?}"),
    };
    steps.iter().map(|step| step.name).collect()
}

#[tokio::test]
async fn record_reads_issue_their_declared_key_steps() {
    let orch = seeded().await;
    // (kind, address, the thread path after the project, text the read returns)
    type Case = (
        ResourceKind,
        &'static str,
        Vec<&'static KeyStep>,
        Option<&'static str>,
    );
    let cases: Vec<Case> = vec![
        (ResourceKind::Issue, "cairn://p/proj/7", vec![], None),
        (
            ResourceKind::IssueComment,
            "cairn://p/proj/7/comments/1",
            vec![],
            None,
        ),
        (
            ResourceKind::Node,
            "cairn://p/proj/7/1/builder",
            vec![],
            None,
        ),
        (
            ResourceKind::NodePermission,
            "cairn://p/proj/7/1/builder/permissions/perm-1",
            vec![],
            None,
        ),
        (
            ResourceKind::NodeQuestion,
            "cairn://p/proj/7/1/builder/questions/q-1",
            vec![],
            None,
        ),
        (
            ResourceKind::Thread,
            "cairn://p/proj/harness",
            vec![&THREAD_TOP_LEVEL_BY_NAME],
            None,
        ),
        (
            ResourceKind::Thread,
            "cairn://p/proj/harness/refusals",
            vec![&THREAD_TOP_LEVEL_BY_NAME, &THREAD_CHILD_BY_NAME],
            None,
        ),
        (
            ResourceKind::Thread,
            "cairn://p/proj/formerly",
            vec![&THREAD_TOP_LEVEL_BY_NAME, &THREAD_TOP_LEVEL_ALIAS],
            None,
        ),
        (
            ResourceKind::ThreadQuestion,
            "cairn://p/proj/harness/questions/q-1",
            vec![
                &THREAD_TOP_LEVEL_BY_NAME,
                &THREAD_SESSION_JOB,
                &QUESTION_BY_SEGMENT,
            ],
            None,
        ),
        (
            ResourceKind::ThreadService,
            "cairn://p/proj/harness/services/tutor?format=json",
            vec![&THREAD_TOP_LEVEL_BY_NAME, &THREAD_SERVICE_HEAD],
            Some("\"v\": 2"),
        ),
        (
            ResourceKind::ThreadService,
            "cairn://p/proj/harness/services/tutor?version=1&format=json",
            vec![&THREAD_TOP_LEVEL_BY_NAME, &THREAD_SERVICE_BY_VERSION],
            Some("\"v\": 1"),
        ),
    ];
    let mut failures = Vec::new();
    let mut covered = Vec::new();
    for (kind, uri, path, returns) in cases {
        covered.push(kind);
        let (rendered, issued) =
            record_steps(crate::read::produce_cairn_resource(&orch, &request(), uri)).await;
        let missing: Vec<&str> = expected_steps(kind, &path)
            .into_iter()
            .filter(|name| !issued.contains(name))
            .collect();
        if !missing.is_empty() {
            failures.push(format!(
                "{kind:?} ({uri}) did not fetch {missing:?}; fetched {issued:?}\n{}",
                rendered.content
            ));
        }
        if let Some(text) = returns {
            if !rendered.content.contains(text) {
                failures.push(format!(
                    "{kind:?} ({uri}) did not return {text:?}:\n{}",
                    rendered.content
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));

    // The worklist: Record and Thread kinds whose production read this test
    // does not yet prove is wired to its declared steps.
    let uncovered: Vec<String> = ResourceKind::ALL
        .iter()
        .filter(|kind| {
            matches!(lookup(**kind), Lookup::Record(_) | Lookup::Thread { .. })
                && !covered.contains(kind)
        })
        .map(|kind| format!("{kind:?}"))
        .collect();
    println!(
        "address wiring: {} Record kinds not yet covered: {}",
        uncovered.len(),
        uncovered.join(", ")
    );
}
