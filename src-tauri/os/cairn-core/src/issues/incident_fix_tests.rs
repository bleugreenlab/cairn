use super::*;
use cairn_common::protocol::DispatchOrigin;
use cairn_core_base::storage::{RowExt, SearchIndex};
use std::sync::Arc;

/// Thread `testing` owns incident cairn/9544 (an open no-verdict); thread
/// `models` owns the fix cairn/9542. cairn/10 holds only a test-failure.
async fn fixture() -> (tempfile::TempDir, Orchestrator) {
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("test.db"))
            .await
            .unwrap(),
    );
    db.execute_script("
      INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
      INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','cairn','/tmp/p',1,1),('q','w','Q','other','/tmp/q',1,1);
      INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('t','p','testing',1,1),('m','p','models',1,1);
      INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES
        ('inc','p',9544,'Incident','backlog','t',1,1),
        ('fix','p',9542,'Fix','active','m',1,1),
        ('fix2','p',9543,'Fix two','active','m',1,1),
        ('flake','p',10,'Flake','backlog','t',1,1),
        ('done','p',11,'Done','closed','m',1,1),
        ('far','q',1,'Elsewhere','active',NULL,1,1);
      UPDATE issues SET closed_at=1 WHERE id='done';
      INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at) VALUES
        ('p','fp-inc',1,'rust-tests:linux','sig','no-verdict','inc',1),
        ('p','fp-flake',1,'crate::test_a','sig','test-failure','flake',1);
      INSERT INTO jobs(id,thread_id,project_id,node_name,agent_config_id,status,created_at,updated_at,uri_segment) VALUES
        ('testing','t','p','thread','thread','running',1,1,'thread'),
        ('models','m','p','thread','thread','running',1,1,'thread');
      INSERT INTO runs(id,project_id,job_id,issue_id,status,created_at,updated_at) SELECT 'r-'||id,project_id,id,issue_id,'live',1,1 FROM jobs;
    ").await.unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db, search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        temp.path().join("config"),
        crate::surface_testing::surface_ports(),
    )
    .boot_at(0)
    .build();
    (temp, orch)
}

fn thread(job: &str) -> CallbackRequest {
    CallbackRequest {
        run_id: Some(format!("r-{job}")),
        ..Default::default()
    }
}

#[cfg(test)]
fn operator() -> CallbackRequest {
    CallbackRequest {
        origin: Some(DispatchOrigin::DesktopOperator),
        ..Default::default()
    }
}

async fn linked(orch: &Orchestrator, incident: &str) -> Vec<String> {
    main_incidents_store::fix_links(&orch.db.local, incident)
        .await
        .unwrap()
        .into_iter()
        .map(|fix| format!("{} by {}", fix.label, fix.by))
        .collect()
}

fn fixes(list: &[&str]) -> Vec<String> {
    list.iter().map(|fix| fix.to_string()).collect()
}

#[tokio::test]
async fn only_the_owning_thread_or_the_operator_links_a_fix() {
    let (_temp, orch) = fixture().await;
    let refused = set(
        &orch,
        &thread("models"),
        "cairn",
        9544,
        &fixes(&["cairn/9542"]),
    )
    .await
    .unwrap_err();
    assert_eq!(
        refused,
        "Only testing (cairn/9544's owning thread) or the operator links a fix to a main incident; nothing was applied."
    );
    assert!(linked(&orch, "inc").await.is_empty());
    let unauthenticated = set(
        &orch,
        &CallbackRequest::default(),
        "cairn",
        9544,
        &fixes(&["9542"]),
    )
    .await
    .unwrap_err();
    assert!(
        unauthenticated.starts_with("Only testing"),
        "{unauthenticated}"
    );

    let reply = set(
        &orch,
        &thread("testing"),
        "cairn",
        9544,
        &fixes(&["cairn://p/cairn/9542"]),
    )
    .await
    .unwrap();
    assert!(
        reply.starts_with("Linked cairn/9542 as fixing cairn/9544 (by testing)"),
        "{reply}"
    );
    assert_eq!(linked(&orch, "inc").await, ["cairn/9542 by testing"]);

    // The operator replaces the set: one kept, one added.
    let reply = set(
        &orch,
        &operator(),
        "cairn",
        9544,
        &fixes(&["9542", "#9543"]),
    )
    .await
    .unwrap();
    assert!(reply.contains("Still linked: cairn/9542."), "{reply}");
    assert_eq!(
        linked(&orch, "inc").await,
        ["cairn/9542 by testing", "cairn/9543 by the operator"]
    );

    // A replacement clears the dropped link; [] clears the rest.
    let reply = set(
        &orch,
        &thread("testing"),
        "cairn",
        9544,
        &fixes(&["cairn/9543"]),
    )
    .await
    .unwrap();
    assert!(
        reply.contains("Cleared the link from cairn/9542."),
        "{reply}"
    );
    assert_eq!(linked(&orch, "inc").await, ["cairn/9543 by the operator"]);
    set(&orch, &thread("testing"), "cairn", 9544, &[])
        .await
        .unwrap();
    assert!(linked(&orch, "inc").await.is_empty());
    let history = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM main_incident_fixes WHERE cleared_at IS NOT NULL AND cleared_by_json <> ''",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(history, 2, "cleared links stay, with who cleared them");

    // Link, clear and link again within one clock second: history rows have
    // their own identity, so the re-link is not a key collision.
    for list in [&["9542"][..], &[], &["9542"]] {
        set(&orch, &thread("testing"), "cairn", 9544, &fixes(list))
            .await
            .unwrap();
    }
    assert_eq!(linked(&orch, "inc").await, ["cairn/9542 by testing"]);
}

#[tokio::test]
async fn a_link_needs_an_eligible_open_incident_and_an_open_fix_in_its_project() {
    let (_temp, orch) = fixture().await;
    let refused = |list: &'static [&'static str], number: i32| {
        let orch = &orch;
        async move {
            set(orch, &operator(), "cairn", number, &fixes(list))
                .await
                .unwrap_err()
        }
    };
    assert!(refused(&["9542"], 10)
        .await
        .starts_with("cairn/10 has no open main incident"));
    assert!(refused(&["9544"], 9544)
        .await
        .starts_with("cairn/9544 is the incident itself"));
    assert!(refused(&["11"], 9544)
        .await
        .starts_with("cairn/11 is resolved"));
    assert!(refused(&["other/1"], 9544)
        .await
        .contains("is not an issue of cairn/9544's project"));
    assert!(refused(&["nine"], 9544)
        .await
        .starts_with("fixedBy names issues by address"));
    // A refusal applies nothing, even beside a valid entry.
    refused(&["9542", "11"], 9544).await;
    assert!(linked(&orch, "inc").await.is_empty());

    orch.db
        .local
        .execute_script("UPDATE issues SET status='closed', closed_at=2 WHERE id='inc';")
        .await
        .unwrap();
    assert!(refused(&["9542"], 9544)
        .await
        .starts_with("cairn/9544 has no open main incident"));
}

#[tokio::test]
async fn a_recorded_compile_red_on_a_macos_lane_accepts_a_fix() {
    use crate::execution::placement::head_of_line::{
        main_break_conn, BreakClass, FixLink, HeadOfLine,
    };

    let (_temp, orch) = fixture().await;
    let output = "\
error[E0308]: mismatched types
   --> os/cairn-core/src/pages/read.rs:284:83
    |
    = note: expected reference
note: function defined here
   --> os/cairn-core/src/mcp/api_client.rs:228:8
    |
error: could not compile `cairn-core` (lib) due to 1 previous error
";
    let evidence = crate::execution::checks::main_compile_evidence(
        "rust-lint-macos",
        "CAIRN_CHECK_RAW=1 bun run check:rust",
        Some(1),
        None,
        output,
    )
    .expect("a rust-lint-macos compile red records evidence");
    for (issue, number, evidence) in [("mac", 20, Some(evidence)), ("bare", 21, None)] {
        let evidence = evidence.map_or_else(
            || "NULL".to_string(),
            |json| format!("'{}'", json.replace('\'', "''")),
        );
        orch.db.local.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at)
               VALUES('{issue}','p',{number},'Incident','backlog','t',1,1);
             INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
               VALUES('p','fp-{issue}',1,'rust-lint-macos','sig','lane-failure','{issue}',1);
             INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                 environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
                 ran_at,duration_ms,cadence,output_tail,compile_diagnostic_json)
               VALUES('o-{issue}','p','c','t','rust-lint-macos','in-{issue}','env',1,'failed',0,0,1,1,1,1,'main','err',{evidence});
             INSERT INTO main_incident_evidence(project_id,fingerprint,event_key,draft_json,body,observation_id,
                 author_principal_json,appearance_snapshot_json,created_at,issue_id,issue_uri,generation,comment_id,filed_at)
               VALUES('p','fp-{issue}','e','{{}}','body','o-{issue}','{{}}','{{}}',1,'{issue}','cairn://p/cairn/{number}',1,'c-{issue}',1);"
        ))
        .await
        .unwrap();
    }

    let reply = set(&orch, &operator(), "cairn", 20, &fixes(&["9542"]))
        .await
        .unwrap();
    assert!(
        reply.starts_with("Linked cairn/9542 as fixing cairn/20"),
        "{reply}"
    );
    assert_eq!(linked(&orch, "mac").await, ["cairn/9542 by the operator"]);
    let heads = orch
        .db
        .local
        .read(|conn| Box::pin(async move { main_break_conn(conn, &["fix".to_string()]).await }))
        .await
        .unwrap();
    assert_eq!(
        heads.get("fix").map(Vec::as_slice),
        Some(
            &[HeadOfLine::MainBreakFix {
                incident: "cairn/20".into(),
                class: BreakClass::CompileBreak,
                lane: "rust-lint-macos".into(),
                link: FixLink::Stamped,
            }][..]
        )
    );

    let refused = set(&orch, &operator(), "cairn", 21, &fixes(&["9542"]))
        .await
        .unwrap_err();
    assert!(
        refused.starts_with("cairn/21 has no open main incident"),
        "a red stored without evidence is not a compile break: {refused}"
    );
}
