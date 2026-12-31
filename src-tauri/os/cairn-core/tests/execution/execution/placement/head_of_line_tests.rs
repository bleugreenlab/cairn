use std::collections::HashMap;

use cairn_core::execution::placement::head_of_line::{
    incident_issue_sql, main_break_conn, stamped_sql, text_values, BreakClass, FixLink, HeadOfLine,
};
use cairn_core_base::storage::{LocalDb, RowExt};

async fn fixture() -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db("head_of_line").await;
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','default','Cairn','cairn','/tmp/cairn',1,1);",
    )
    .await
    .unwrap();
    db
}

async fn issue(db: &LocalDb, id: &str, number: i64) {
    db.execute_script(format!(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('{id}','p',{number},'Issue {id}','active',1,1);"
    ))
    .await
    .unwrap();
}

async fn incident(db: &LocalDb, issue_id: &str, class: &str, lane: &str, compile: bool) {
    let fp = format!("fp-{issue_id}");
    let diagnostics = if compile { "'{\"crates\":[]}'" } else { "NULL" };
    db.execute_script(format!(
        "INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
           VALUES('p','{fp}',1,'{lane}','sig','{class}','{issue_id}',1);
         INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
             environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
             ran_at,duration_ms,cadence,output_tail,compile_diagnostic_json)
           VALUES('o-{fp}','p','c','t','rust-tests','in-{fp}','env',1,'failed',0,0,1,1,1,1,'manual','err',{diagnostics});
         INSERT INTO main_incident_evidence(project_id,fingerprint,event_key,draft_json,body,observation_id,
             author_principal_json,appearance_snapshot_json,created_at,issue_id,issue_uri,generation,comment_id,filed_at)
           VALUES('p','{fp}','e','{{}}','body','o-{fp}','{{}}','{{}}',1,'{issue_id}','cairn://p/cairn/1',1,'c-{fp}',1);"
    ))
    .await
    .unwrap();
}

async fn stamp(db: &LocalDb, incident: &str, fix: &str, cleared: bool) {
    let cleared = if cleared { "2" } else { "NULL" };
    db.execute_script(format!(
        "INSERT INTO main_incident_fixes(id,project_id,incident_issue_id,fix_issue_id,stamped_by_json,stamped_at,cleared_at)
           VALUES('{incident}-{fix}','p','{incident}','{fix}','{{}}',1,{cleared});"
    ))
    .await
    .unwrap();
}

async fn heads(db: &LocalDb, ids: &[&str]) -> HashMap<String, HeadOfLine> {
    let ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
    db.read(move |conn| {
        let ids = ids.clone();
        Box::pin(async move { main_break_conn(conn, &ids).await })
    })
    .await
    .unwrap()
    .into_iter()
    .filter_map(|(issue, reasons)| HeadOfLine::first(reasons).map(|head| (issue, head)))
    .collect()
}

#[tokio::test]
async fn every_lookup_seeks_by_issue() {
    let db = fixture().await;
    for (sql, seeks) in [
        (
            incident_issue_sql(2),
            &[
                "idx_main_incidents_issue",
                "sqlite_autoindex_issues_1 (id=?)",
            ][..],
        ),
        (
            stamped_sql(2),
            &[
                "idx_main_incidents_issue",
                "sqlite_autoindex_issues_1 (id=?)",
            ][..],
        ),
    ] {
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {sql}"),
                text_values(&["a".into(), "b".into()]),
                |row| row.text(3),
            )
            .await
            .unwrap();
        for seek in seeks {
            assert!(
                plan.iter().any(|line| line.contains(seek)),
                "{seek}: {plan:#?}"
            );
        }
        for trap in [
            "idx_issues_project",
            "sqlite_autoindex_main_incidents_1 (project_id=?",
            "MULTI-INDEX AND",
        ] {
            assert!(
                !plan.iter().any(|line| line.contains(trap)),
                "{trap}: {plan:#?}"
            );
        }
    }
}

fn break_fix(incident: &str, class: BreakClass, lane: &str, link: FixLink) -> HeadOfLine {
    HeadOfLine::MainBreakFix {
        incident: incident.into(),
        class,
        lane: lane.into(),
        link,
    }
}

#[tokio::test]
async fn an_open_no_verdict_incidents_own_issue_qualifies() {
    let db = fixture().await;
    issue(&db, "inc", 9544).await;
    incident(&db, "inc", "no-verdict", "rust-tests:linux", false).await;
    let found = heads(&db, &["inc"]).await;
    let head = &found["inc"];
    assert_eq!(
        head,
        &break_fix(
            "cairn/9544",
            BreakClass::NoVerdict,
            "rust-tests:linux",
            FixLink::IncidentIssue
        )
    );
    assert_eq!(
        head.phrase(),
        "fixes main no-verdict cairn/9544 (rust-tests:linux)"
    );
    assert_eq!(
        HeadOfLine::decode(&HeadOfLine::encode(Some(head))).as_ref(),
        Some(head)
    );
}

#[tokio::test]
async fn only_compile_breaks_and_no_verdicts_qualify() {
    let db = fixture().await;
    let cases = [
        (
            "compile-lane",
            "lane-failure",
            true,
            Some(BreakClass::CompileBreak),
        ),
        (
            "compile-nv",
            "no-verdict",
            true,
            Some(BreakClass::CompileBreak),
        ),
        ("plain-lane", "lane-failure", false, None),
        ("test", "test-failure", true, None),
        ("gap", "evidence-gap", false, None),
        ("infra", "infrastructure", false, None),
        ("config", "configuration-failure", false, None),
    ];
    for (n, (id, class, compile, _)) in cases.iter().enumerate() {
        issue(&db, id, n as i64 + 1).await;
        incident(&db, id, class, "macos-compile", *compile).await;
    }
    let ids: Vec<&str> = cases.iter().map(|case| case.0).collect();
    let found = heads(&db, &ids).await;
    for (n, (id, class, _, expected)) in cases.iter().enumerate() {
        let got = found.get(*id).map(|head| match head {
            HeadOfLine::MainBreakFix { class, .. } => *class,
            other => panic!("{other:?}"),
        });
        assert_eq!(got, *expected, "{class} ({id})");
        if expected.is_some() {
            assert_eq!(
                found[*id].phrase(),
                format!("fixes main compile break cairn/{} (macos-compile)", n + 1)
            );
        }
    }
}

#[tokio::test]
async fn a_stamped_fix_qualifies_until_cleared_or_the_incident_closes() {
    let db = fixture().await;
    issue(&db, "inc", 9544).await;
    issue(&db, "fix", 9542).await;
    issue(&db, "old", 9540).await;
    incident(&db, "inc", "lane-failure", "rust-tests:linux", true).await;
    stamp(&db, "inc", "fix", false).await;
    stamp(&db, "inc", "old", true).await;
    let found = heads(&db, &["inc", "fix", "old"]).await;
    assert_eq!(
        found.get("fix"),
        Some(&break_fix(
            "cairn/9544",
            BreakClass::CompileBreak,
            "rust-tests:linux",
            FixLink::Stamped
        ))
    );
    assert!(found.contains_key("inc"));
    assert!(!found.contains_key("old"), "a cleared stamp grants nothing");

    db.execute_script("UPDATE issues SET status='closed', closed_at=5 WHERE id='inc';")
        .await
        .unwrap();
    assert!(
        heads(&db, &["inc", "fix"]).await.is_empty(),
        "a closed incident drops both paths"
    );
}

#[tokio::test]
async fn self_promotion_never_qualifies() {
    let db = fixture().await;
    issue(&db, "inc", 9544).await;
    incident(&db, "inc", "no-verdict", "rust-tests:linux", false).await;
    db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,description,status,parent_issue_id,created_at,updated_at)
           VALUES('self','p',2,'Fix rust-tests:linux no-verdict',
                  '<!-- cairn-main-incident: fp-inc -->','active','inc',1,1);
         INSERT INTO labels(id,workspace_id,name,color,created_at,updated_at)
           VALUES('l','default','incident:no-verdict:rust-tests:linux','red',1,1);
         INSERT INTO issue_labels(issue_id,label_id,created_at) VALUES('self','l',1);
         INSERT INTO issues(id,project_id,number,title,status,closed_at,created_at,updated_at)
           VALUES('dup','p',3,'Duplicate','closed',2,1,1);",
    )
    .await
    .unwrap();
    let found = heads(&db, &["self", "dup"]).await;
    assert!(found.is_empty(), "{found:?}");
}

#[test]
fn one_reason_is_stored_when_several_hold() {
    let nv = break_fix(
        "cairn/1",
        BreakClass::NoVerdict,
        "a",
        FixLink::IncidentIssue,
    );
    let compile = break_fix("cairn/2", BreakClass::CompileBreak, "b", FixLink::Stamped);
    assert_eq!(HeadOfLine::first([nv, compile.clone()]), Some(compile));
}
