use std::sync::Arc;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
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
        crate::test_support::test_surface_ports(),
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

fn expected_steps(kind: ResourceKind, path: &[&'static KeyStep]) -> Vec<&'static str> {
    let lookup = lookup(kind);
    let steps: Vec<&'static KeyStep> = match lookup {
        Lookup::Record { chain, .. } => chain.to_vec(),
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

    let uncovered: Vec<String> = ResourceKind::ALL
        .iter()
        .filter(|kind| {
            matches!(
                lookup(**kind),
                Lookup::Record { .. } | Lookup::Thread { .. }
            ) && !covered.contains(kind)
        })
        .map(|kind| format!("{kind:?}"))
        .collect();
    println!(
        "address wiring: {} Record kinds not yet covered: {}",
        uncovered.len(),
        uncovered.join(", ")
    );
}

#[tokio::test]
async fn status_callback_batches_key_steps_and_keeps_target_order() {
    use cairn_common::read::{ReadBatchEnvelope, SegmentKind};
    use cairn_mcp::handlers::read::batch::handle_read_batch;

    let orch = seeded().await;
    orch.db.local.execute_script(
        "UPDATE issues SET status='merged', merged_at=1700000000, updated_at=1800000000 WHERE id='i';
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at,closed_at)
           VALUES('i8','p',8,'Second','closed',1,1800000000,1700000001);"
    ).await.unwrap();

    let mut request = request();
    request.tool = "read_batch".into();
    request.run_id = Some("r1".into());
    let paths = [
        "cairn://p/proj/7?status",
        "cairn://help?kind=issue",
        "cairn:@/8?status",
        "cairn://p/proj/7?status",
        "cairn://p/proj/9?status",
        "cairn://p/proj/7?status&format=json",
        "cairn://p/proj/check-observations/321?status",
    ];
    request.payload = serde_json::json!({ "paths": paths, "include_bodies": true });
    let (result, steps) = record_steps(handle_read_batch(&orch, &request)).await;
    let reply: ReadBatchEnvelope = serde_json::from_str(&result).unwrap();
    let bodies = reply.bodies.unwrap();
    assert_eq!(
        reply
            .segments
            .iter()
            .map(|s| s.uri.as_str())
            .collect::<Vec<_>>(),
        paths
    );
    assert_eq!(bodies[0], bodies[3]);
    let merged = cairn_core::internal::clock::stamp(1700000000).unwrap();
    assert!(
        bodies[0].contains(&format!("merged {merged} · read ")),
        "{}",
        bodies[0]
    );
    assert!(bodies[2].starts_with("Second · closed "), "{}", bodies[2]);
    assert!(bodies[4].starts_with("No record at this address."));
    assert_eq!(reply.segments[5].kind, SegmentKind::Error);
    assert!(bodies[6].starts_with("No status:"));
    assert_eq!(
        steps
            .iter()
            .filter(|&&step| step == "issue by number")
            .count(),
        1,
        "{steps:?}"
    );

    request.payload = serde_json::json!({
        "paths": vec!["cairn://p/proj/7?status"; 129],
        "include_bodies": true,
    });
    let (result, steps) = record_steps(handle_read_batch(&orch, &request)).await;
    let reply: ReadBatchEnvelope = serde_json::from_str(&result).unwrap();
    assert!(steps.is_empty(), "{steps:?}");
    assert_eq!(reply.segments.len(), 129);
    assert!(reply.segments.iter().all(|s| s.kind == SegmentKind::Error));
}

#[tokio::test]
async fn status_providers_use_current_versions_generations_and_event_dates() {
    use cairn_common::identity::PrincipalRef;
    use cairn_core::internal::clock::{stamp, stamp_millis};
    use cairn_mcp::handlers::read::batch::handle_read_batch;

    let orch = seeded().await;
    let proposer = serde_json::to_string(&PrincipalRef::Agent {
        node: "cairn://p/proj/harness".into(),
        run_id: None,
    })
    .unwrap();
    orch.db.local.execute_script(format!(r#"
        INSERT INTO artifacts(id,job_id,artifact_type,data,output_name,version,created_at,updated_at,confirmed)
          VALUES('a1','j','plan','{{"secret":"must not render"}}','plan',1,1700000000,1700000001,1),
                ('a2','j','plan','{{"secret":"must not render"}}','plan',2,1700000002,1800000000,0);
        UPDATE threads SET session_job_id='tj' WHERE id='th';
        INSERT INTO artifacts(id,job_id,artifact_type,data,output_name,version,created_at,updated_at)
          VALUES('thread-plan','tj','plan','{{}}','plan',3,1700000007,1800000000);
        INSERT INTO tenets(id,project_id,number,proposing_thread_id,slug,statement,status,verdict,answered_at,origin,proposer_principal_json,created_at,updated_at)
          VALUES('t1','p',12,'th','use-keys','Use keys','approved','yes',1700000003,'standing','{proposer}',1,1800000000);
        INSERT INTO metrics(id,project_id,name,owner_name,source_kind,unit,generation,created_by,created_at_ms,updated_at_ms)
          VALUES(99,'p','latency','harness','push','ms',2,'fixture',1,1),
                (100,'p','empty','harness','push',NULL,2,'fixture',1,1);
        INSERT INTO metric_readings(metric_id,generation,status,at_ms,recorded_at_ms,value,error)
          VALUES(99,1,'ok',1700000020000,1800000000000,77,NULL),
                (99,2,'ok',1700000004000,1800000000000,3,NULL),
                (99,2,'failed',1700000030000,1800000000000,NULL,'failed measurement'),
                (100,1,'ok',1700000004000,1800000000000,88,NULL);
        INSERT INTO check_requests(id,project_id,suite,consumer,requester_ref,priority,state,accepted_at_ms,queued_at_ms,state_since_ms,updated_ms,number)
          VALUES('legacy-check','p','rust-tests','requested','operator','interactive','queued',1700000002000,1700000005000,1700000005000,1800000000000,32);
        INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
          VALUES('cohort','w','fenced_command','done',1,1700000006);
        INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at,report_json,number)
          VALUES('legacy-command','w','fenced_command','fixture','cohort','done',1,1700000006,'{{"evidence":{{"exitCode":1}}}}',18);
    "#)).await.unwrap();

    let mut request = request();
    request.tool = "read_batch".into();
    request.payload = serde_json::json!({ "paths": [
        "cairn://p/proj/7/1/builder/plan?status",
        "cairn://p/proj/7/1/builder/artifact?status",
        "cairn://p/proj/tenets/12?status",
        "cairn://p/proj/tenets/use-keys?status",
        "cairn://p/proj/metrics/latency?status",
        "cairn://p/proj/metrics/empty?status",
        "cairn://p/proj/check-requests/32?status",
        "cairn://p/proj/check-requests/legacy-check?status",
        "cairn://requests/18?status",
        "cairn://requests/legacy-command?status",
        "cairn://p/proj/7?status",
        "cairn://p/proj/harness/artifact?status",
        "cairn://p/proj/formerly/artifact?status"
    ], "include_bodies": true });
    let result = handle_read_batch(&orch, &request).await;
    let reply: cairn_common::read::ReadBatchEnvelope = serde_json::from_str(&result).unwrap();
    assert!(reply.affordances.is_empty());
    let lines = reply.bodies.unwrap();
    for (index, expected) in [
        (
            0,
            format!("plan v2 · written {}", stamp(1700000002).unwrap()),
        ),
        (
            2,
            format!("Use keys · approved {}", stamp(1700000003).unwrap()),
        ),
        (
            4,
            format!(
                "latency · 3 ms measured {}",
                stamp_millis(1700000004000).unwrap()
            ),
        ),
        (
            5,
            "empty · no successful reading for the current definition.".into(),
        ),
        (
            6,
            format!(
                "rust-tests · queued since {}",
                stamp_millis(1700000005000).unwrap()
            ),
        ),
        (
            8,
            format!(
                "fenced_command · done, exit 1 at {}",
                stamp(1700000006).unwrap()
            ),
        ),
        (
            10,
            "Status unavailable: no dated summary for this active issue.".into(),
        ),
        (
            11,
            format!("plan v3 · written {}", stamp(1700000007).unwrap()),
        ),
    ] {
        assert!(
            lines[index].starts_with(&expected),
            "wanted {expected:?}, got {:?}",
            lines[index]
        );
    }
    for (a, b) in [(0, 1), (2, 3), (6, 7), (8, 9), (11, 12)] {
        assert_eq!(lines[a], lines[b]);
    }
    assert!(!reply.text.contains("must not render"));
}

#[tokio::test]
async fn a_numbered_check_request_keeps_its_output_and_citation_after_relocation() {
    let orch = seeded().await;
    let db = &orch.db.local;
    let citation = "cairn://p/proj/check-results/unit?observation=recorded-unit";
    let answer = serde_json::json!({
        "state": "complete",
        "result": {
            "checkName": "unit", "commitSha": "tested", "treeHash": "tree", "inputHash": "input",
            "environmentFingerprint": "environment", "observationRef": citation,
            "reusable": false, "disposition": "fresh", "passed": true, "verified": true,
            "exitCode": 0, "outputTail": "durable check output"
        }
    });
    db.execute(
        "INSERT INTO check_requests(id,project_id,suite,consumer,requester_ref,priority,state,
                accepted_at_ms,state_since_ms,updated_ms,number,outcome_json)
         VALUES('completed-check','p','unit','write','node','write_check','recorded',1,1,1,32,?1)",
        (answer.to_string(),),
    )
    .await
    .unwrap();
    let read = |json| super::check_requests::read_check_request(&orch, "proj", "32", json);
    let before = (read(false).await.unwrap(), read(true).await.unwrap());
    assert!(before.0.contains("durable check output"), "{}", before.0);
    assert!(before.0.contains(citation), "{}", before.0);
    let value: serde_json::Value = serde_json::from_str(&before.1).unwrap();
    assert_eq!(value["uri"], "cairn://p/proj/check-requests/32");
    assert_eq!(
        value["observation"]["result"]["outputTail"],
        "durable check output"
    );
    assert_eq!(value["observation"]["result"]["observationRef"], citation);

    db.write(|conn| {
        Box::pin(async move {
            cairn_db::storage::check_request_payloads::normalize(conn, "completed-check").await
        })
    })
    .await
    .unwrap();
    assert_eq!(
        (read(false).await.unwrap(), read(true).await.unwrap()),
        before
    );
}
