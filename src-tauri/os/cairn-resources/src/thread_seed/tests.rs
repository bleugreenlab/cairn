use crate::thread_record::{Intent, JournalRow, ThreadRecord};
use cairn_core_base::storage::{migrated_test_db, LocalDb};
use cairn_core_base::threads::{compaction, compaction::ChildMark};
use cairn_db::turso::params;
use cairn_tenets::{TenetOrigin, TenetStatus, TenetView};

mod approvals;
mod budget;
mod child_queries;
mod children;
mod folding;
mod missing_output;
mod node_seed;
mod placement;
mod record;
mod relevance;
mod replacement;
mod rotation;
mod store;
mod tenets;

const THREAD_JOB: &str = "job-thread";
const DONE_CHILD: &str = "cairn://p/prj/20";
const OPEN_CHILD: &str = "cairn://p/prj/21";

const NOW: i64 = 10_000;

fn tenet(number: i64, status: TenetStatus, text: &str) -> TenetView {
    use cairn_tenets::{AnswerSource, TenetRow};
    let answered = status.has_verdict();
    let row = TenetRow {
        id: format!("t{number}"),
        project_id: "p".into(),
        number,
        proposing_thread_id: "thread".into(),
        slug: None,
        statement: text.to_string(),
        rationale: None,
        status,
        verdict: answered.then_some(if status == TenetStatus::Declined {
            cairn_tenets::Verdict::No
        } else {
            cairn_tenets::Verdict::Yes
        }),
        comment: None,
        answered_by: None,
        answer_appearance: None,
        answer_source: answered.then_some(AnswerSource::Device),
        answered_at: answered.then_some(1_700_000_000 + number),
        supersedes: Vec::new(),
        revision: 1,
        answered_revision: answered.then_some(1),
        origin: TenetOrigin::Standing,
        legacy: None,
        contradiction_alerted_at: None,
        proposer: cairn_common::identity::PrincipalRef::Agent {
            node: "cairn://p/prj/t/topic".into(),
            run_id: None,
        },
        created_at: 1_699_000_000,
        updated_at: 1_700_000_000,
        structure: Default::default(),
    };
    TenetView {
        uri: format!("cairn://p/prj/tenets/{number}"),
        project_key: "prj".into(),
        proposing_thread: "prj/topic".into(),
        proposing_thread_name: Some("topic".into()),
        superseded_by: None,
        supersedes_added: Vec::new(),
        answerer_label: answered.then(|| "anonymous device d-1".to_string()),
        policy_label: "Releases on: answered".into(),
        gates: Vec::new(),
        revisions: Vec::new(),
        rewording: None,
        evidence: Vec::new(),
        thread_your_calls: 0,
        tree: Default::default(),
        row,
    }
}

fn record(tenets: Vec<TenetView>) -> ThreadRecord {
    ThreadRecord {
        intent: Intent {
            current_intent: "Keep going.".into(),
            working: String::new(),
        },
        journal_open: vec![journal_row(3, "question", "What next?")],
        open_total: 1,
        journal_recent: Vec::new(),
        headlines: Vec::new(),
        headlines_live: 0,
        headline_reader: cairn_core_base::threads::headlines::ReaderCursor::operator_unread(),
        read_at: 0,
        tenets,
        thread_id: "thread".into(),
        project_id: "p".into(),
        project_key: "prj".into(),
        thread_name: "topic".into(),
    }
}

fn journal_row(id: i64, kind: &str, note: &str) -> JournalRow {
    JournalRow {
        id,
        ts: "2026-11-06T01:02:03Z".into(),
        kind: kind.into(),
        note: note.into(),
        refs: Vec::new(),
    }
}

struct ThreadFixture {
    db: std::sync::Arc<LocalDb>,
    thread_id: String,
}

impl std::ops::Deref for ThreadFixture {
    type Target = LocalDb;

    fn deref(&self) -> &Self::Target {
        &self.db
    }
}

async fn thread_fixture(name: &str) -> ThreadFixture {
    let db = std::sync::Arc::new(migrated_test_db(name).await);
    let thread_id = format!("seed-{}", uuid::Uuid::new_v4());
    db.execute_script(format!(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-thread','p',1,'Platform thread','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('{thread_id}','p','platform','active','none',1,1);
             INSERT INTO thread_intent(thread_id, id) VALUES ('{thread_id}', 1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
               VALUES ('i-done','p',20,'Running panel for the executor fleet','merged','none',1,1,'{thread_id}');
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
               VALUES ('i-open','p',21,'Lease renewal backoff','active','none',1,1,'{thread_id}');
             INSERT INTO executions(id, recipe_id, project_id, status, started_at, seq)
               VALUES ('e','recipe','p','running',1,1);
             INSERT INTO jobs(id, execution_id, thread_id, project_id, status, uri_segment, node_name, current_session_id, created_at, updated_at)
               VALUES ('job-thread','e','{thread_id}','p','running','thread','thread','sess-1',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-1','job-thread','claude','open',1,1,1);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-1','job-thread','i-thread','running',1,1);",
    ))
    .await
    .unwrap();

    turn(&db, 1, "Shape of the executor protocol. We should settle on lease-based residency before anything else.", None).await;
    turn(
        &db,
        2,
        &format!("Please file the running panel as {DONE_CHILD} and get it moving."),
        Some("MERGED_CHILD_TURN_TWO"),
    )
    .await;
    turn(
        &db,
        3,
        &format!("Checking on {DONE_CHILD} now."),
        Some("MERGED_CHILD_TURN_THREE"),
    )
    .await;
    turn(
        &db,
        4,
        &format!("Backoff for lease renewal is still open at {OPEN_CHILD}."),
        Some("OPEN_CHILD_TURN_FOUR"),
    )
    .await;
    for sequence in 5..=14 {
        turn(
            &db,
            sequence,
            &format!("recent turn {sequence}"),
            Some("RECENT_BODY"),
        )
        .await;
    }
    ThreadFixture { db, thread_id }
}

async fn turn(db: &LocalDb, sequence: i64, user: &str, assistant: Option<&str>) {
    let turn_id = format!("turn-{sequence}");
    db.execute(
        "INSERT INTO turns(id, session_id, run_id, job_id, sequence, created_at, updated_at)
             VALUES (?1,'sess-1','run-1','job-thread',?2,?2,?2)",
        params![turn_id.as_str(), sequence],
    )
    .await
    .unwrap();
    insert_event(
        db,
        &format!("ev-{sequence}-user"),
        sequence * 10,
        "user",
        &serde_json::json!({ "content": user }).to_string(),
        &turn_id,
    )
    .await;
    if let Some(assistant) = assistant {
        insert_event(
            db,
            &format!("ev-{sequence}-assistant"),
            sequence * 10 + 1,
            "assistant",
            &serde_json::json!({ "content": assistant }).to_string(),
            &turn_id,
        )
        .await;
    }
}

async fn insert_event(
    db: &LocalDb,
    id: &str,
    sequence: i64,
    event_type: &str,
    data: &str,
    turn_id: &str,
) {
    db.execute(
        "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES (?1,'run-1',?2,?2,?3,?4,?2,?5)",
        params![id, sequence, event_type, data, turn_id],
    )
    .await
    .unwrap();
}

async fn mark_done_child(db: &LocalDb) {
    compaction::mark_child_terminal(
        db,
        THREAD_JOB,
        &ChildMark {
            child_issue_id: "i-done".to_string(),
            child_issue_uri: DONE_CHILD.to_string(),
            child_title: "Running panel for the executor fleet".to_string(),
            final_status: "merged".to_string(),
            marked_at: 35,
        },
    )
    .await
    .unwrap();
}

async fn write_intent(fixture: &ThreadFixture, intent: &str) {
    cairn_core_base::threads::db_store::ThreadStore::open(&fixture.db, &fixture.thread_id)
        .await
        .unwrap()
        .execute(
            "UPDATE intent SET current_intent = ?1 WHERE id = 1",
            params![intent],
        )
        .await
        .unwrap();
}

async fn append_journal(fixture: &ThreadFixture, kind: &str, note: &str) {
    cairn_core_base::threads::db_store::ThreadStore::open(&fixture.db, &fixture.thread_id)
        .await
        .unwrap()
        .execute(
            "INSERT INTO journal(kind, note) VALUES (?1, ?2)",
            params![kind, note],
        )
        .await
        .unwrap();
}

async fn make_open_child_live(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES ('e-open-old','build','i-open','p','complete',1,1,'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-open','build','i-open','p','running',2,2);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('job-open-stale','e-open-old','i-open','p','failed','builder','builder',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('job-open-build','e-open','i-open','p','complete','builder','builder',2,2);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, started_at, created_at, updated_at)
               VALUES ('job-open-review','e-open','i-open','p','running','review','review',3,3,3);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-open','job-open-build','i-open','running',1,1);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-open-review','job-open-review','i-open','starting',3,3);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, github_pr_number)
               VALUES ('mr-open','job-open-build','p','i-open','Lease renewal backoff','feat/lease','main','open',10,10,892);
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, background)
               VALUES ('q-open','run-open','job-open-review','[{\"question\":\"which backoff curve?\"}]',20,1);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-open','run-open',1,9_100,'assistant','{}',9_100);",
    )
    .await
    .unwrap();
    for (name, verdict) in [
        ("rust-tests", "passed"),
        ("lint", "passed"),
        ("lint", "failed"),
    ] {
        observe_check(db, name, verdict).await;
    }
}

async fn observe_check(db: &LocalDb, check_name: &str, verdict: &str) {
    static RAN_AT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(100);
    let ran_at = RAN_AT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    db.execute(
        "INSERT INTO check_result_observations(
                 id, project_id, commit_sha, tree_hash, check_name, input_hash,
                 environment_fingerprint, exit_code, verdict, complete, reusable,
                 parser_version, result_schema_version, ran_at, duration_ms, job_id,
                 cadence, output_tail
             ) VALUES (?1,'p','sha','tree',?2,'input','env',
                       CASE WHEN ?3 = 'passed' THEN 0 ELSE 1 END,?3,1,1,1,1,?4,1,'job-open-build','write','')",
        params![format!("obs-{ran_at}"), check_name, verdict, ran_at],
    )
    .await
    .unwrap();
}

const DAY: i64 = 86_400;

fn with_recent_evidence(mut view: TenetView, at: i64) -> TenetView {
    view.evidence.push(cairn_tenets::TenetEvidence {
        source_uri: "cairn://p/prj/5012".into(),
        sign: "contradicts".into(),
        confidence: 0.82,
        measured_by: Some("logprobs".into()),
        evaluated_at: at,
        dismissal: None,
        matched_terms: Vec::new(),
    });
    view
}

const NODE_JOB: &str = "job-node";

async fn node_fixture(name: &str, turns: i64, body: &str, addressed: bool) -> LocalDb {
    let db = migrated_test_db(name).await;
    let issue = if addressed { "'i-node'" } else { "NULL" };
    db.execute_script(format!(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-node','p',7,'Coordinate the port','active','none',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-node','recipe','i-node','p','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, current_session_id, created_at, updated_at)
               VALUES ('job-node','e-node',{issue},'p','running','coordinator','coordinator','sess-n',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-n','job-node','claude','open',1,1,1);
             INSERT INTO runs(id, job_id, issue_id, session_id, status, created_at, updated_at)
               VALUES ('run-n','job-node','i-node','sess-n','running',1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, confirmed)
               VALUES ('a-plan','job-node','plan',1,'{{}}',1,'plan',1,1,1);"
    ))
    .await
    .unwrap();
    for sequence in 1..=turns {
        let turn_id = format!("turn-{sequence}");
        let assistant = if sequence == turns {
            format!("NEWEST_TURN_MARKER {body}")
        } else {
            format!("Reply {sequence}. {body}")
        };
        db.execute(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, created_at, updated_at)
                 VALUES (?1,'sess-n','run-n','job-node',?2,?2,?2)",
            params![turn_id.as_str(), sequence],
        )
        .await
        .unwrap();
        for (offset, kind, content) in [
            (
                0,
                "user",
                format!("Step {sequence}: carry on with the port. {body}"),
            ),
            (1, "assistant", assistant),
        ] {
            db.execute(
                "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
                     VALUES (?1,'run-n',?2,?2,?3,?4,?2,?5)",
                params![
                    format!("ev-{sequence}-{kind}"),
                    sequence * 10 + offset,
                    kind,
                    serde_json::json!({ "content": content }).to_string(),
                    turn_id.as_str()
                ],
            )
            .await
            .unwrap();
        }
    }
    db
}

async fn node_job(db: &LocalDb) -> cairn_core::db_records::DbJob {
    db.read(|conn| {
        Box::pin(async move {
            cairn_core::internal::execution::jobs::load_job_conn(conn, NODE_JOB)
                .await
                .map(Option::unwrap)
        })
    })
    .await
    .unwrap()
}
