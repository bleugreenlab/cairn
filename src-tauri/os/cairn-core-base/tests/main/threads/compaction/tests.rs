use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_core_base::threads::compaction::*;

async fn seed_job(db: &LocalDb) {
    db.execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at) VALUES ('i','p',1,'T','active','none',1,1);
             INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at) VALUES ('j','i','p','running','thread','thread',1,1);",
        )
        .await
        .unwrap();
}

fn mark(id: &str, at: i64) -> ChildMark {
    ChildMark {
        child_issue_id: id.to_string(),
        child_issue_uri: format!("cairn://p/prj/{id}"),
        child_title: format!("child {id}"),
        final_status: "merged".to_string(),
        marked_at: at,
    }
}

fn entry(uri: &str, start: i64, end: i64) -> TocEntry {
    TocEntry {
        source: EntrySource::Child,
        overview: format!("work on {uri}"),
        content_uri: uri.to_string(),
        child_issue_id: Some("c1".to_string()),
        start_block: start,
        end_block: end,
        start_turn_id: None,
        end_turn_id: None,
    }
}

const BEFORE: &str = "sess-1";

const AFTER: &str = "sess-2";

fn applied(entries: Vec<TocEntry>, consumed: Vec<String>) -> AppliedCompaction {
    AppliedCompaction {
        trigger: CompactionTrigger::Expiry,
        source_session_id: BEFORE.to_string(),
        entries,
        seed_bytes: 60_000,
        source_bytes: 9_000,
        candidate_bytes: 300,
        compacted_through_block: Some(4),
        recency_start_block: 5,
        consumed_child_issue_ids: consumed,
        minted_eras: Vec::new(),
        record_bytes: 1_000,
        record_sections: RecordSections {
            intent: 400,
            journal: 300,
            headlines: 100,
            tenets_index: 200,
            ..RecordSections::default()
        },
        prefix_bytes: Some(240_000),
        eras_through_seq: None,
        history_revision: 0,
    }
}

#[tokio::test]
async fn a_generation_records_its_prefix_and_record_sections() {
    let db = cairn_core_base::storage::migrated_test_db("thread-generation-sections.db").await;
    seed_job(&db).await;
    persist_generation(&db, "j", &applied(Vec::new(), Vec::new()), 1_000)
        .await
        .unwrap();
    let (prefix, sections) = db
        .query_opt(
            "SELECT prefix_bytes, record_sections_json FROM thread_compactions WHERE job_id = 'j'",
            (),
            |row| Ok((row.opt_i64(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prefix, Some(240_000));
    let sections: serde_json::Value = serde_json::from_str(&sections).unwrap();
    assert_eq!(sections["intent"], 400);
    assert_eq!(sections["tenets_index"], 200);
    assert_eq!(sections["tenets_awaiting"], 0);
}

#[tokio::test]
async fn re_marking_a_child_is_a_no_op() {
    let db = cairn_core_base::storage::migrated_test_db("thread-mark-idempotent.db").await;
    seed_job(&db).await;

    mark_child_terminal(&db, "j", &mark("c1", 100))
        .await
        .unwrap();
    let mut later = mark("c1", 200);
    later.final_status = "closed".to_string();
    mark_child_terminal(&db, "j", &later).await.unwrap();

    let marks = unconsumed_marks(&db, "j", BEFORE).await.unwrap();
    assert_eq!(
        marks.len(),
        1,
        "duplicate terminal delivery created a second mark"
    );
    assert_eq!(marks[0].marked_at, 100);
    assert_eq!(marks[0].final_status, "merged");
}

#[tokio::test]
async fn a_rotated_generation_consumes_its_marks_and_leaves_the_rest() {
    let db = cairn_core_base::storage::migrated_test_db("thread-mark-consumption.db").await;
    seed_job(&db).await;
    mark_child_terminal(&db, "j", &mark("c1", 100))
        .await
        .unwrap();
    mark_child_terminal(&db, "j", &mark("c2", 200))
        .await
        .unwrap();

    persist_generation(
        &db,
        "j",
        &applied(
            vec![entry("cairn://p/prj/t/c1", 0, 3)],
            vec!["c1".to_string()],
        ),
        1_000,
    )
    .await
    .unwrap();

    let remaining = unconsumed_marks(&db, "j", AFTER).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].child_issue_id, "c2");
}

#[tokio::test]
async fn re_marking_a_consumed_child_does_not_resurrect_it() {
    let db = cairn_core_base::storage::migrated_test_db("thread-mark-no-resurrect.db").await;
    seed_job(&db).await;
    mark_child_terminal(&db, "j", &mark("c1", 100))
        .await
        .unwrap();
    persist_generation(
        &db,
        "j",
        &applied(
            vec![entry("cairn://p/prj/t/c1", 0, 3)],
            vec!["c1".to_string()],
        ),
        1_000,
    )
    .await
    .unwrap();

    mark_child_terminal(&db, "j", &mark("c1", 300))
        .await
        .unwrap();

    assert!(
        unconsumed_marks(&db, "j", AFTER).await.unwrap().is_empty(),
        "a consumed mark came back"
    );
}

#[tokio::test]
async fn generations_advance_and_the_latest_table_of_contents_wins() {
    let db = cairn_core_base::storage::migrated_test_db("thread-generations.db").await;
    seed_job(&db).await;

    persist_generation(
        &db,
        "j",
        &applied(vec![entry("cairn://p/prj/t/c1", 0, 3)], vec![]),
        1_000,
    )
    .await
    .unwrap();
    let mut second_compaction = applied(
        vec![
            entry("cairn://p/prj/t/c1", 0, 3),
            entry("cairn://p/prj/t/c2", 4, 9),
        ],
        vec![],
    );
    second_compaction.source_session_id = AFTER.to_string();
    let second = persist_generation(&db, "j", &second_compaction, 2_000)
        .await
        .unwrap();

    assert_eq!(second, 2);
    assert_eq!(
        latest_applied_generation(&db, "j", "sess-3").await.unwrap(),
        Some(2)
    );

    let entries = applied_entries(&db, "j", "sess-3").await.unwrap().entries;
    assert_eq!(
        entries.len(),
        2,
        "the newest generation carries the whole table of contents"
    );
    assert_eq!(entries[0].content_uri, "cairn://p/prj/t/c1");
    assert_eq!(entries[1].content_uri, "cairn://p/prj/t/c2");
    assert_eq!(entries[1].start_block, 4);
}

#[tokio::test]
async fn a_generation_whose_rotation_never_landed_leaves_the_retry_fully_armed() {
    let db = cairn_core_base::storage::migrated_test_db("thread-pending-generation.db").await;
    seed_job(&db).await;
    mark_child_terminal(&db, "j", &mark("c1", 100))
        .await
        .unwrap();
    persist_generation(
        &db,
        "j",
        &applied(
            vec![entry("cairn://p/prj/t/c1", 0, 3)],
            vec!["c1".to_string()],
        ),
        1_000,
    )
    .await
    .unwrap();

    assert_eq!(
        unconsumed_marks(&db, "j", BEFORE).await.unwrap().len(),
        1,
        "a failed rotation disarmed the size trigger"
    );
    assert!(
        applied_entries(&db, "j", BEFORE)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "a seed that never reached an agent claimed its turns anyway"
    );
    assert_eq!(
        latest_applied_generation(&db, "j", BEFORE).await.unwrap(),
        None
    );

    persist_generation(
        &db,
        "j",
        &applied(
            vec![entry("cairn://p/prj/t/c1", 0, 3)],
            vec!["c1".to_string()],
        ),
        2_000,
    )
    .await
    .unwrap();
    let generations: Vec<i64> = db
        .query_all(
            "SELECT generation FROM thread_compactions WHERE job_id = 'j' ORDER BY generation",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        generations.len(),
        1,
        "an abandoned generation was left behind"
    );

    assert!(unconsumed_marks(&db, "j", AFTER).await.unwrap().is_empty());
    assert_eq!(
        applied_entries(&db, "j", AFTER)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
}
