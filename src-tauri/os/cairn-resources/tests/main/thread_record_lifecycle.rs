use crate::common;

use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_tenets::{AnswerSource, NewTenet, TenetOrigin, TenetStatus};
use serde_json::json;

const PROJECT: &str = "rec";
const THREAD: &str = "library";

async fn fixture(
    run: &str,
) -> (
    tempfile::TempDir,
    std::sync::Arc<LocalDb>,
    cairn_core::internal::orchestrator::Orchestrator,
) {
    let (temp, db, orch, _repo) = common::project_resource_fixture(PROJECT).await;
    common::seed_authenticated_thread_run(&db, &format!("project-{PROJECT}"), THREAD, run).await;
    (temp, db, orch)
}

fn thread_id(run: &str) -> String {
    format!("thread-{run}")
}

async fn store(
    db: &std::sync::Arc<LocalDb>,
    run: &str,
) -> cairn_core_base::threads::db_store::ThreadStore {
    cairn_core_base::threads::db_store::ThreadStore::open(db, &thread_id(run))
        .await
        .unwrap()
}

#[tokio::test]
async fn a_thread_keeps_its_intent_and_journal_through_the_row_grammar() {
    let run = "r-record";
    let (_temp, db, orch) = fixture(run).await;
    crate::callback_fixtures::change_resource_as_run(
        &orch,
        json!([{
            "target": "cairn:~/db/intent/1",
            "mode": "patch",
            "payload": {"current_intent": "Standing up the library.", "working": "reading packs"}
        }]),
        Some(run),
    )
    .await;
    let stamped = store(&db, run)
        .await
        .query_one(
            "SELECT current_intent, updated_at FROM intent WHERE id = 1",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(stamped.0, "Standing up the library.");
    assert!(
        stamped.1.is_some_and(|at| at.ends_with('Z')),
        "a patch stamps updated_at"
    );

    crate::callback_fixtures::change_resource_as_run(
        &orch,
        json!([{
            "target": "cairn:~/db/journal",
            "mode": "append",
            "payload": {"kind": "watch", "note": "Lease renewal", "refs": ["cairn://p/rec/4"]}
        }]),
        Some(run),
    )
    .await;

    crate::callback_fixtures::change_resource_as_run(
        &orch,
        json!([{
            "target": "cairn:~/db/journal/1",
            "mode": "patch",
            "payload": {"resolution": "Renewed through 2027"}
        }]),
        Some(run),
    )
    .await;
    let row = store(&db, run)
        .await
        .query_one(
            "SELECT refs, resolved_at FROM journal WHERE id = 1",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(row.0, r#"["cairn://p/rec/4"]"#);
    assert!(row.1.is_some(), "patching a resolution stamps resolved_at");
    let written = db
        .query_one(
            "SELECT i.text_written_at IS NOT NULL, j.text_written_at IS NULL
               FROM thread_intent i JOIN thread_journal j ON j.thread_id = i.thread_id
              WHERE i.thread_id = ?1",
            (thread_id(run),),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(written, (1, 1), "only a change to the text dates the text");
}

#[tokio::test]
async fn a_thread_session_keeps_no_artifacts_and_its_arc_reads_as_history() {
    let run = "r-artifacts";
    let (_temp, db, orch) = fixture(run).await;
    db.execute(
        "INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, version, created_at, updated_at, confirmed)
         VALUES ('a-old', ?1, 'arc', 'arc', '{\"current_intent\":\"The old direction\"}', 1, 3, 3, 1)",
        (format!("job-{run}"),),
    )
    .await
    .unwrap();

    for (target, lead) in [
        ("cairn:~/arc", "`cairn:~/arc` is retired."),
        ("cairn:~/artifact", "A thread keeps no artifacts"),
    ] {
        let refused = crate::callback_fixtures::change_resource_as_run(
            &orch,
            json!([{"target": target, "mode": "create", "payload": {"current_intent": "x"}}]),
            Some(run),
        )
        .await;
        assert!(refused.contains(lead), "{target}: {refused}");
        assert!(refused.contains("cairn:~/db/intent/1"), "{refused}");
    }
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM artifacts", ())
            .await
            .unwrap(),
        Some(1),
        "a refused write stores nothing"
    );

    let read = crate::callback_fixtures::read_resource(
        &orch,
        format!("cairn://p/{PROJECT}/t/{THREAD}/arc"),
    )
    .await;
    assert!(read.contains("The old direction"), "{read}");
}

#[tokio::test]
async fn a_migrated_rulings_multi_paragraph_rationale_renders_byte_exact() {
    let run = "r-fidelity";
    let (_temp, db, orch) = fixture(run).await;

    let rationale = "The builder followed the prescription and could not make the test fail.\n\
                     \nCause: the command reports the refusal on stderr and still exits 0, so the \
                     failure reached the wrapper looking like success.\n\nCOROLLARY: every caller \
                     that already discards that verdict became a new defect site.";
    let tenet = NewTenet {
        project_id: format!("project-{PROJECT}"),
        proposing_thread_id: thread_id(run),
        slug: Some("retry-needs-a-representable-failure".into()),
        statement: "A retry wrapper is a no-op unless the failure it retries is representable"
            .into(),
        rationale: Some(rationale.to_string()),
        status: TenetStatus::Approved,
        verdict: Some(cairn_tenets::Verdict::Yes),
        comment: None,
        answered_by: None,
        answer_source: Some(AnswerSource::Migrated),
        answered_at: Some(1_700_000_000),
        supersedes: Vec::new(),
        origin: TenetOrigin::MigratedRuling,
        legacy: Some(json!({
            "rationale": rationale,
            "provenance": [format!("cairn://p/{PROJECT}/t/{THREAD}")],
            "legacy_key": format!("{}:retry-needs-a-representable-failure", thread_id(run)),
            "original_slug": "retry-needs-a-representable-failure",
        })),
        proposer: cairn_common::identity::PrincipalRef::Agent {
            node: format!("cairn://p/{PROJECT}/t/{THREAD}"),
            run_id: None,
        },
        now: 100,
    };
    db.write(move |conn| {
        let tenet = tenet.clone();
        Box::pin(async move {
            cairn_tenets::insert_conn(conn, &tenet).await?;
            Ok::<_, DbError>(())
        })
    })
    .await
    .expect("the tenet is stored");

    let rendered = crate::callback_fixtures::read_resource(
        &orch,
        format!("cairn://p/{PROJECT}/tenets/retry-needs-a-representable-failure"),
    )
    .await;
    assert!(
        rendered.contains(&format!("## Rationale\n\n{rationale}\n\n")),
        "a migrated ruling's multi-paragraph rationale renders under Rationale \
         byte-exact, blank lines and all: {rendered}"
    );
    assert_eq!(
        rendered.matches("COROLLARY").count(),
        1,
        "the rationale renders once, not again under Migrated ruling: {rendered}"
    );
    assert!(!rendered.contains("- rationale:"), "{rendered}");
    assert!(!rendered.contains("legacy_key"), "{rendered}");
}
