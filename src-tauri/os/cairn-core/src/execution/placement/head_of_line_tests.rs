//! What grants head of line and what never does, read against a migrated
//! store seeded the way main cadence and the merge queue write it.

use cairn_db::storage::merge_queue::{
    self as mq, BatchAssembly, BatchPurpose, BatchState, BatchTransition, CheckIn,
    EntryDisposition, EntryPriority, Fenced, NewBatch, NewEntry, NewOutboxItem, Pool, RiskTier,
    WithdrawReason,
};

use super::*;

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

/// An incident of `class` filed on `issue_id`, with one evidence row whose
/// observation carries compiler diagnostics when `compile`.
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

async fn facts(db: &LocalDb, ids: &[&str], now_ms: i64) -> Facts {
    let ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
    db.read(move |conn| {
        let ids = ids.clone();
        Box::pin(async move { issues_conn(conn, &ids, now_ms).await })
    })
    .await
    .unwrap()
}

/// The main-break reason each issue stores.
async fn heads(db: &LocalDb, ids: &[&str]) -> HashMap<String, HeadOfLine> {
    facts(db, ids, 0)
        .await
        .by_issue
        .into_iter()
        .filter_map(|(issue, reasons)| HeadOfLine::first(reasons).map(|head| (issue, head)))
        .collect()
}

/// Each lookup seeks its table by the issue id, never a project-wide index
/// prefix or an intersection of the two.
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
        (
            queue_fix_sql(2),
            &[
                "SEARCH n USING INDEX idx_merge_queue_entries_issue (issue_id=?)",
                "sqlite_autoindex_merge_queue_fixes_1 (entry_id=?)",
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

/// Nothing a filer can write about its own issue grants the tier.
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

fn entry(issue: &str, now_ms: i64, fix_round: i64, reentry_of: Option<String>) -> NewEntry {
    NewEntry {
        project_id: "p".into(),
        issue_id: issue.into(),
        branch: format!("agent/{issue}"),
        head_sha: format!("h-{issue}-{now_ms}"),
        authorization_ref: format!("auth-{issue}-{now_ms}"),
        priority: if fix_round > 0 {
            EntryPriority::QueueFix
        } else {
            EntryPriority::Ordinary
        },
        risk_tier: RiskTier::Ordinary,
        risk_reason: None,
        scope_json: None,
        reentry_of,
        fix_round,
        publication_id: None,
        execution_id: None,
        node_id: None,
        submission_id: None,
        precondition: None,
        now_ms,
    }
}

async fn check_in(db: &LocalDb, new: NewEntry) -> String {
    match mq::check_in(db, &new).await.unwrap() {
        CheckIn::Inserted(id) => id,
        other => panic!("expected an insert, got {other:?}"),
    }
}

async fn batch(db: &LocalDb, entry_id: &str) -> String {
    let new = NewBatch {
        project_id: "p".into(),
        pool: Pool::H,
        purpose: BatchPurpose::Ordinary,
        parent_batch_id: None,
        incident_ref: None,
        base_sha: "base".into(),
        entry_ids: vec![entry_id.to_string()],
        now_ms: 10,
    };
    match mq::create_batch(db, &new).await.unwrap() {
        BatchAssembly::Created(id) => id,
        other => panic!("expected a batch, got {other:?}"),
    }
}

fn transition(batch: &str, generation: i64, to: BatchState) -> BatchTransition {
    BatchTransition {
        batch_id: batch.into(),
        expected_generation: generation,
        to,
        wait: None,
        reason: None,
        entries: Vec::new(),
        outbox: Vec::new(),
        incident: None,
        now_ms: 20,
    }
}

/// A solo batch of `entry_id` that runs red and ejects it.
async fn eject(db: &LocalDb, entry_id: &str) {
    let batch = batch(db, entry_id).await;
    let sealed = mq::seal_candidate(db, &batch, 0, "cand", "tree", "{}", 11)
        .await
        .unwrap();
    assert_eq!(sealed, Fenced::Applied { generation: 1 });
    let running = mq::transition_batch(db, &transition(&batch, 1, BatchState::Running))
        .await
        .unwrap();
    assert_eq!(running, Fenced::Applied { generation: 2 });
    let mut red = transition(&batch, 2, BatchState::Ejected);
    red.entries = vec![(entry_id.to_string(), EntryDisposition::Ejected)];
    red.outbox = vec![NewOutboxItem {
        dedupe_key: format!("ejected:{entry_id}"),
        kind: mq::CONFIRMED_EJECTION.into(),
        subject_id: entry_id.into(),
        payload_json: "{}".into(),
    }];
    assert_eq!(
        mq::transition_batch(db, &red).await.unwrap(),
        Fenced::Applied { generation: 3 }
    );
}

/// The harness's open fix for an ejected entry, repaired by `x-{issue}` until
/// `deadline_ms`.
async fn open_fix(db: &LocalDb, entry_id: &str, issue: &str, deadline_ms: i64) {
    use cairn_db::storage::merge_queue_fixes as fixes;
    let opened = fixes::open(
        db,
        &fixes::NewFix {
            entry_id: entry_id.into(),
            project_id: "p".into(),
            issue_id: issue.into(),
            incident_ref: None,
            ejection: "code_failure".into(),
            landed_sha: "landed".into(),
            original_head: "head".into(),
            diagnostics: String::new(),
            fix_round: 0,
            execution_id: format!("x-{issue}"),
            opened_at_ms: 1,
            deadline_ms,
        },
    )
    .await
    .unwrap();
    assert!(matches!(opened, fixes::Opened::Inserted(_)), "{opened:?}");
}

#[tokio::test]
async fn only_the_open_unexpired_repair_of_a_latest_ejected_entry_leads() {
    let db = fixture().await;
    let first = check_in(&db, entry("round0", 1, 0, None)).await;
    eject(&db, &first).await;
    open_fix(&db, &first, "round0", 100).await;
    let second = check_in(&db, entry("round1", 2, 1, None)).await;
    eject(&db, &second).await;
    open_fix(&db, &second, "round1", 100).await;
    let late = check_in(&db, entry("late", 2, 0, None)).await;
    eject(&db, &late).await;
    open_fix(&db, &late, "late", 40).await;
    let unfixed = check_in(&db, entry("unfixed", 2, 0, None)).await;
    eject(&db, &unfixed).await;
    let spent = check_in(&db, entry("spent", 3, 2, None)).await;
    eject(&db, &spent).await;
    open_fix(&db, &spent, "spent", 100).await;
    // The breaker escalated the incident it was ejected under.
    let incident = mq::open_incident(&db, "p", "[]", 3).await.unwrap();
    mq::attach_incident(&db, std::slice::from_ref(&spent), &incident, 3)
        .await
        .unwrap();
    mq::settle_incident(&db, &incident, mq::IncidentState::Escalated, 3)
        .await
        .unwrap();
    let old = check_in(&db, entry("reentered", 4, 0, None)).await;
    eject(&db, &old).await;
    open_fix(&db, &old, "reentered", 100).await;
    check_in(&db, entry("reentered", 5, 1, Some(old))).await;
    check_in(&db, entry("queued", 6, 0, None)).await;
    let withdrawn = check_in(&db, entry("withdrawn", 7, 0, None)).await;
    mq::withdraw(&db, &withdrawn, WithdrawReason::FilerRequested, 8)
        .await
        .unwrap();
    let batched = check_in(&db, entry("batched", 9, 0, None)).await;
    batch(&db, &batched).await;

    let found = facts(
        &db,
        &[
            "round0",
            "round1",
            "late",
            "unfixed",
            "spent",
            "reentered",
            "queued",
            "withdrawn",
            "batched",
        ],
        50,
    )
    .await;
    let mut qualified: Vec<&str> = found.by_execution.keys().map(String::as_str).collect();
    qualified.sort();
    // A passed deadline, no fix, an escalated incident and a later entry each
    // take the grant away.
    assert_eq!(qualified, ["x-round0", "x-round1"]);
    assert_eq!(
        found.for_entry("round0", "x-round0"),
        Some(HeadOfLine::QueueFix {
            entry_id: first,
            fix_round: 0
        })
    );
    assert_eq!(
        found.for_entry("round0", "build-round0"),
        None,
        "the issue's resting build execution does not lead"
    );
    assert_eq!(
        found.by_execution["x-round1"].phrase(),
        "queue-fix repair, round 2, of an ejected merge-queue head"
    );
}

/// A queue fix is stored ahead of a main-break fix on the same issue, and a
/// compile break ahead of a no-verdict.
#[test]
fn one_reason_is_stored_when_several_hold() {
    let nv = break_fix(
        "cairn/1",
        BreakClass::NoVerdict,
        "a",
        FixLink::IncidentIssue,
    );
    let compile = break_fix("cairn/2", BreakClass::CompileBreak, "b", FixLink::Stamped);
    let queue = HeadOfLine::QueueFix {
        entry_id: "e".into(),
        fix_round: 0,
    };
    assert_eq!(
        HeadOfLine::first([nv.clone(), compile.clone()]),
        Some(compile.clone())
    );
    assert_eq!(HeadOfLine::first([nv, compile, queue.clone()]), Some(queue));
}
