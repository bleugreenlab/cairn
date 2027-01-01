use crate::thread_record::Intent;
use cairn_core_base::resource_support::values::seed_tokens;
use cairn_core_base::storage::migrated_test_db;
use cairn_db::turso::params;
use cairn_tenets::TenetStatus;
use cairn_tokenize::Family;

use super::{
    append_journal, journal_row, record, tenet, thread_fixture, write_intent, ThreadFixture,
    DONE_CHILD, NOW, THREAD_JOB,
};
use crate::thread_seed::compose::compose_thread_seed;
use crate::thread_seed::record::{
    journal_line, render_intent, render_journal, render_record, render_thread_record,
    JOURNAL_BUDGET_TOKENS, POINTER_SCAN_BYTES,
};
use crate::thread_seed::tenets::recency_rank;

#[test]
fn volatile_working_state_is_carried_beside_durable_intent() {
    let rendered = render_intent(&Intent {
        current_intent: "Keep the durable direction.".into(),
        working: "Ratify A, then watch B, then start C.".into(),
    });
    assert!(rendered.contains("Ratify A, then watch B, then start C."));
}

#[test]
fn a_cut_note_carries_its_row_address_and_refs_ride_on_the_line() {
    let mut row = journal_row(42, "lesson", &"word ".repeat(200));
    row.refs = vec!["cairn://p/prj/20".into(), "cairn://p/prj/21".into()];
    let line = journal_line(&row);
    assert!(
        line.ends_with(
            "… (full: cairn:~/db/journal/42) (refs: cairn://p/prj/20, cairn://p/prj/21)\n"
        ),
        "{line}"
    );
}

#[test]
fn open_rows_past_the_read_or_the_budget_are_counted_on_one_line() {
    let mut record = record(Vec::new());
    record.journal_open = (1..=40)
        .rev()
        .map(|id| journal_row(id, "watch", &format!("watch {id} {}", "x ".repeat(90))))
        .collect();
    record.open_total = 55;
    record.journal_recent = vec![journal_row(99, "event", "RECENT_ENTRY")];
    let (journal, _) = render_journal(&record);
    assert!(
        seed_tokens(&journal) <= JOURNAL_BUDGET_TOKENS,
        "{} tokens",
        seed_tokens(&journal)
    );
    let shown = journal.matches("- **watch**").count();
    assert!(shown > 0 && shown < 40, "{shown} shown");
}

#[tokio::test]
async fn a_stored_headline_five_hours_from_expiry_says_so_and_a_retired_one_is_gone() {
    let db = std::sync::Arc::new(migrated_test_db("seed-headlines.db").await);
    let store = cairn_core_base::threads::testing::seed_record(&db, "seed-headlines").await;
    store
        .execute_script(
            "INSERT INTO headlines(line, ref, until) VALUES
                   ('Assuming the lease holds.', 'cairn://p/cairn/1',
                    strftime('%Y-%m-%dT%H:%M:%SZ','now','+5 hours'));
                 INSERT INTO headlines(line, ref) VALUES ('Merged the cap.', 'https://example.com/pr');
                 INSERT INTO headlines(line, ref) VALUES ('Retired.', 'cairn://p/cairn/3');
                 UPDATE headlines SET until = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE line = 'Retired.';",
        )
        .await
        .unwrap();
    let (headlines, live) = crate::thread_record::read_headlines(&db, "seed-headlines")
        .await
        .unwrap();
    assert_eq!(live, 2);
    let mut record = record(Vec::new());
    record.headlines = headlines;
    record.headlines_live = live;
    let rendered = render_thread_record(&record, &[]).text;
    assert!(
        rendered.contains(
            "- #2 · new — Merged the cap. (https://example.com/pr)\n- #1 · new — Assuming the lease holds. (cairn://p/cairn/1) · expires in 5h\n"
        ),
        "{rendered}"
    );
    assert!(!rendered.contains("Retired."), "{rendered}");
}

#[test]
fn the_journal_budget_never_displaces_intent_or_tenets() {
    let mut record = record(vec![tenet(
        4,
        TenetStatus::Approved,
        "Ship the lease change",
    )]);
    record.intent.current_intent = "LONG_INTENT ".repeat(800);
    record.journal_open = (1..=40)
        .rev()
        .map(|id| journal_row(id, "question", &"q ".repeat(300)))
        .collect();
    record.open_total = 40;
    let ranked = recency_rank(&record.tenets);
    let rendered = render_thread_record(&record, &ranked).text;
    assert_eq!(rendered.matches("LONG_INTENT").count(), 800);
    let journal =
        &rendered[rendered.find("## Journal").unwrap()..rendered.find("## Headlines").unwrap()];
    assert!(seed_tokens(journal) <= JOURNAL_BUDGET_TOKENS + 10);
}

async fn write_working(fixture: &ThreadFixture, working: &str) {
    cairn_core_base::threads::db_store::ThreadStore::open(&fixture.db, &fixture.thread_id)
        .await
        .unwrap()
        .execute(
            "UPDATE intent SET working = ?1 WHERE id = 1",
            params![working],
        )
        .await
        .unwrap();
}

fn pointer_section(content: &str) -> Option<&str> {
    let section = &content[content.find("## Pointers in this record")?..];
    Some(&section[..section.find("\n\n## ").unwrap_or(section.len())])
}

#[tokio::test]
async fn the_seed_dates_the_addresses_its_record_names_tracked_ones_first() {
    let db = thread_fixture("thread-seed-pointers.db").await;
    let bare = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    assert_eq!(pointer_section(&bare.content), None);

    db.execute(
        "UPDATE issues SET merged_at = 1704067200 WHERE id = 'i-done'",
        (),
    )
    .await
    .unwrap();
    write_intent(
        &db,
        "Posture: `cairn:~/db/intent/1`; via cairn://mcp/consult/ask.",
    )
    .await;
    write_working(
        &db,
        &format!("Tracking cairn:@/20, {DONE_CHILD} and cairn://p/prj/999."),
    )
    .await;
    let clipped = format!("{} cairn://p/prj/2145", "x".repeat(385));
    cairn_core_base::threads::db_store::ThreadStore::open(&db.db, &db.thread_id)
        .await
        .unwrap()
        .execute(
            "INSERT INTO journal(kind, note, refs) VALUES ('watch', ?1, ?2)",
            params![
                clipped.as_str(),
                r#"["cairn://p/prj/998","cairn://p/prj/20","cairn://p/prj/t/platform"]"#
            ],
        )
        .await
        .unwrap();

    append_journal(&db, "lesson", "Newer journal row: cairn://p/prj/997.").await;

    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    let (authored, _) = seed
        .content
        .split_once("## Pointers in this record")
        .unwrap();
    assert!(
        authored.find("cairn://p/prj/998").unwrap() < authored.find("cairn://p/prj/997").unwrap()
    );
    let section = pointer_section(&seed.content).expect("the record names addresses");
    let lines: Vec<&str> = section
        .lines()
        .filter(|line| line.starts_with("- "))
        .collect();
    assert_eq!(lines.len(), 5, "{section}");
    assert!(
        lines[0].starts_with(
            "- `cairn:~/db/intent/1` · “Posture: `cairn:~/db/intent/1`; via cairn://mcp/consult/ask.” · written "
        ),
        "{section}"
    );
    assert!(
        lines[1].starts_with("- `cairn:@/20` · ") && lines[1].contains("merged 20"),
        "{section}"
    );
    assert_eq!(
        lines[2],
        "- `cairn://p/prj/999` · No record at this address."
    );
    assert_eq!(
        lines[3],
        "- `cairn://p/prj/997` · No record at this address."
    );
    assert_eq!(
        lines[4],
        "- `cairn://p/prj/998` · No record at this address."
    );
    assert!(
        seed.content.find(section) < seed.content.find("## Children"),
        "{}",
        seed.content
    );
}

#[tokio::test]
async fn the_pointer_section_keeps_its_own_ceiling_and_leaves_the_record_alone() {
    let db = thread_fixture("thread-seed-pointer-ceiling.db").await;
    append_journal(&db, "watch", "Lease renewal.").await;
    let mut working = format!("cairn://p/prj/metrics/{} ", "abcdef".repeat(2_000));
    for number in 900..990 {
        working.push_str(&format!("cairn://p/prj/{number} "));
    }
    working.push_str(&"x".repeat(POINTER_SCAN_BYTES));
    working.push_str(" cairn://p/prj/12345");
    write_working(&db, &working).await;

    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    let section = pointer_section(&seed.content).unwrap();
    assert!(
        cairn_tokenize::count(section, Family::V5) <= crate::status::SEED_POINTER_BUDGET_TOKENS
    );
    assert!(!section.contains("metrics/"), "{section}");
    assert!(section.contains("- `cairn://p/prj/900` · "), "{section}");
    let displayed = section
        .lines()
        .filter(|line| line.starts_with("- `"))
        .count();
    assert!((1..48).contains(&displayed), "{section}");
    assert!(
        section.contains(&format!(
            "Pointers omitted by lookup or output limits: {}.",
            91 - displayed
        )),
        "{section}"
    );
    assert!(
        section.ends_with("Pointer scan clipped by the byte limit; additional omissions unknown."),
        "{section}"
    );
    let record = render_record(&db, THREAD_JOB, NOW).await;
    assert!(seed.content.starts_with(record.text.trim()));
    assert_eq!(seed.record_bytes, record.text.len() as i64);
}

#[tokio::test]
async fn a_rebuilt_session_sees_what_the_other_threads_rows_say_now() {
    let db = thread_fixture("thread-seed-thread-rows.db").await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('other-id', 'p', 'other', 1, 1);
             INSERT INTO thread_intent(thread_id, id) VALUES ('other-id', 1);",
    )
    .await
    .unwrap();
    let other = cairn_core_base::threads::db_store::ThreadStore::open(&db.db, "other-id")
        .await
        .unwrap();
    other
        .execute_script(
            "UPDATE intent SET current_intent = 'Fleet hold in force.' WHERE id = 1;
                 CREATE TABLE board(id INTEGER PRIMARY KEY);
                 INSERT INTO board VALUES (1), (2);",
        )
        .await
        .unwrap();
    write_intent(
        &db,
        "Waiting on cairn://p/prj/t/other/db/intent/1 and cairn://p/prj/t/other/db/board/1.",
    )
    .await;
    append_journal(&db, "watch", "See cairn://p/prj/t/other/db/board/2 later.").await;

    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    let section = pointer_section(&seed.content).unwrap();
    assert!(
        section.contains("“Fleet hold in force.” · written "),
        "{section}"
    );
    assert!(
        section.contains("/db/board/1` · `board` row 1 · no recorded date"),
        "{section}"
    );
    assert!(!section.contains("/db/board/2"), "{section}");

    other
        .execute(
            "UPDATE intent SET current_intent = 'Fleet hold lifted.' WHERE id = 1",
            (),
        )
        .await
        .unwrap();
    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    let section = pointer_section(&seed.content).unwrap();
    assert!(section.contains("“Fleet hold lifted.”"), "{section}");
    assert!(!section.contains("in force"), "{section}");

    let mut working = String::new();
    for id in 1..=40 {
        other
            .execute(
                "INSERT INTO journal(kind, note) VALUES ('watch', ?1)",
                params![format!("{id} {}", "lease renewal ".repeat(30))],
            )
            .await
            .unwrap();
        working.push_str(&format!("cairn://p/prj/t/other/db/journal/{id} "));
    }
    write_working(&db, &working).await;
    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    let section = pointer_section(&seed.content).unwrap();
    assert!(seed_tokens(section) <= crate::status::SEED_POINTER_BUDGET_TOKENS as usize);
    assert!(section.contains("/db/journal/5` · “5 lease"), "{section}");
    assert!(
        section.contains("- Pointers omitted by lookup or output limits: "),
        "{section}"
    );
}
