use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core_base::threads::compaction::EntrySource;
use cairn_db::turso::params;

use super::{
    make_open_child_live, mark_done_child, thread_fixture, write_intent, NOW, OPEN_CHILD,
    THREAD_JOB,
};
use crate::thread_seed::children::load::load_children;
use crate::thread_seed::children::{collapsed_census, ChildStatus, CENSUS_TERMINAL_CHILDREN};
use crate::thread_seed::compose::compose_thread_seed;

#[tokio::test]
async fn a_failed_child_with_a_held_rerun_is_live_not_history() {
    use cairn_core::internal::execution::gates::census::test_support::{
        hold_execution, HELD_SUMMARY,
    };
    let db = thread_fixture("thread-seed-failed-held.db").await;
    let mut script = String::new();
    for n in 0..(CENSUS_TERMINAL_CHILDREN as i64 + 2) {
        script.push_str(&format!(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
                   VALUES ('i-old-{n}','p',{},'Old work {n}','merged','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'));\n",
            100 + n
        ));
    }
    script.push_str(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
               VALUES ('i-retry','p',500,'Retry once green','failed','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'));
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES ('e-failed','build','i-retry','p','failed',1,1,'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-rerun','build','i-retry','p','held',2,2);",
    );
    db.execute_script(&script).await.unwrap();
    hold_execution(&db, "e-rerun").await;

    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    assert!(
        seed.content.contains(&format!(
            "- `cairn://p/prj/500` **failed** · held · Retry once green\n  exec 2 — {HELD_SUMMARY}\n"
        )),
        "the failed+held child lost its census: {}",
        seed.content
    );
}

#[test]
fn the_census_counts_and_names_unverified_checks_apart() {
    use cairn_checks::verdict::VerdictState;
    let child = ChildStatus {
        uri: "cairn://p/prj/23".into(),
        title: "Lint the port".into(),
        status: "active".into(),
        child_progress: None,
        nodes: vec![],
        failures: vec![],
        pr: None,
        open_merge_requests: Vec::new(),
        armed_merges: Vec::new(),
        checks: vec![
            ("typecheck".into(), VerdictState::Passed),
            ("rust-lint".into(), VerdictState::Unverified),
            ("api".into(), VerdictState::Failed),
        ],
        unanswered_questions: 0,
        last_activity_at: None,
        resolved_at: None,
        done_report: None,
        held: vec![],
        wont_start: vec![],
        approvals: vec![],
        missing_outputs: vec![],
    };
    assert_eq!(
        child.check_summary().as_deref(),
        Some("checks 1✓ 1⚠ (rust-lint) 1✗ (api)")
    );
}

#[tokio::test]
async fn a_claimed_node_with_no_run_reads_as_not_launched() {
    let db = thread_fixture("thread-seed-not-launched.db").await;
    make_open_child_live(&db).await;
    db.execute("DELETE FROM runs WHERE id = 'run-open-review'", ())
        .await
        .unwrap();

    let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
        .await
        .unwrap();
    let child = children
        .iter()
        .find(|child| child.uri == OPEN_CHILD)
        .unwrap();
    assert_eq!(
        child.nodes,
        vec![
            ("builder".into(), "complete".into()),
            ("review".into(), "not_launched".into()),
        ]
    );
    let line = child.detail_line(NOW);
    assert!(line.contains("builder ✓ review ○ not launched"), "{line}");
    assert!(!line.contains('◐'), "{line}");
}

#[tokio::test]
async fn the_census_reports_a_live_child_and_collapses_a_finished_one() {
    let db = thread_fixture("thread-seed-children.db").await;
    mark_done_child(&db).await;
    make_open_child_live(&db).await;
    write_intent(&db, "Getting the fleet onto lease-based residency.").await;

    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

    assert!(
        seed.content.contains(
            "- `cairn://p/prj/21` **active** · Lease renewal backoff\n  \
                 builder ✓ review ◐ · PR #892 open · checks 1✓ 1✗ (lint) · \
                 1 unanswered question · active 15m ago\n"
        ),
        "the live child's census line is wrong: {}",
        seed.content
    );

    assert!(
        seed.content
            .contains("- `cairn://p/prj/20` **merged** · Running panel for the executor fleet\n"),
        "the merged child's census line is wrong: {}",
        seed.content
    );

    assert!(seed.content.starts_with("## Intent\n"), "{}", seed.content);
    let journal = seed.content.find("## Journal").expect("a journal section");
    let children = seed
        .content
        .find("## Children")
        .expect("a children section");
    let eras = seed.content.find("## Eras").expect("an eras section");
    assert!(journal < children && children < eras);
    assert!(!seed.content.contains("## Arc"));
}

#[tokio::test]
async fn failed_projection_census_keeps_the_current_node_and_reason_in_history() {
    let db = thread_fixture("thread-seed-failed-projection.db").await;
    make_open_child_live(&db).await;
    db.execute_script(
        "UPDATE issues SET status = 'failed' WHERE id = 'i-open';
             UPDATE executions SET status = 'failed' WHERE id = 'e-open';
             UPDATE jobs SET status = 'failed' WHERE id = 'job-open-review';
             INSERT INTO runs(id, job_id, issue_id, status, error_message, created_at, updated_at)
               VALUES ('run-review-failed','job-open-review','i-open','crashed',
                       'Review backend refused the session',30,30);
             UPDATE merge_requests SET status = 'closed' WHERE id = 'mr-open';",
    )
    .await
    .unwrap();
    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    assert!(seed.content.contains("**failed**"), "{}", seed.content);
    assert!(
        seed.content
            .contains("review Failed: Review backend refused the session"),
        "{}",
        seed.content
    );
    assert!(
        !seed.content.contains("builder Failed"),
        "stale attempt leaked: {}",
        seed.content
    );
    let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
        .await
        .unwrap();
    let collapsed = collapsed_census(&children, "cairn://p/prj/t/platform", usize::MAX);
    assert!(
        collapsed.contains("review Failed: Review backend refused the session"),
        "{collapsed}"
    );
}

#[tokio::test]
async fn failed_projection_census_ignores_replaced_jobs_in_the_current_execution() {
    let db = thread_fixture("thread-seed-replaced-failure.db").await;
    make_open_child_live(&db).await;
    db.execute_script(
        "UPDATE jobs SET status = 'failed', recipe_node_id = 'review-node' WHERE id = 'job-open-review';
             INSERT INTO runs(id, job_id, issue_id, status, error_message, created_at, updated_at)
               VALUES ('run-review-old','job-open-review','i-open','crashed',
                       'Superseded review failure',30,30);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, recipe_node_id, uri_segment, node_name, started_at, created_at, updated_at)
               VALUES ('job-review-retry','e-open','i-open','p','running','review-node','review-2','review',4,4,4);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-review-retry','job-review-retry','i-open','live',40,40);",
    )
    .await
    .unwrap();

    let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
        .await
        .unwrap();
    let child = children
        .iter()
        .find(|child| child.uri == OPEN_CHILD)
        .unwrap();
    assert_eq!(
        child.nodes,
        vec![
            ("builder".into(), "complete".into()),
            ("review".into(), "running".into()),
        ]
    );
    assert!(child.failures.is_empty(), "{child:?}");
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test]
async fn failed_projection_census_keeps_status_without_detail_and_bounds_recorded_reasons() {
    let db = thread_fixture("thread-seed-bounded-failure.db").await;
    make_open_child_live(&db).await;
    db.execute(
        "UPDATE jobs SET status = 'failed' WHERE id = 'job-open-review'",
        (),
    )
    .await
    .unwrap();
    let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
        .await
        .unwrap();
    let child = children
        .iter()
        .find(|child| child.uri == OPEN_CHILD)
        .unwrap();
    assert_eq!(child.failures, vec!["review Failed"]);
    assert_eq!(db.live_connections(), 0);

    let reason = "Backend refused the session.\n".repeat(200);
    db.execute(
        "INSERT INTO runs(id, job_id, issue_id, status, error_message, created_at, updated_at)
               VALUES ('run-review-bounded','job-open-review','i-open','crashed',?1,30,30)",
        params![reason.clone()],
    )
    .await
    .unwrap();
    let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
        .await
        .unwrap();
    let child = children
        .iter()
        .find(|child| child.uri == OPEN_CHILD)
        .unwrap();
    assert_eq!(
        child.failures,
        vec![format!(
            "review Failed: {}",
            cairn_attention::delivery::one_line_excerpt(&reason)
        )]
    );
    assert!(!child.failures[0].contains('\n'));
    assert!(child.failures[0].len() < reason.len());
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test]
async fn an_unmarked_child_is_never_folded_into_a_chapter() {
    let db = thread_fixture("thread-seed-unmarked.db").await;

    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();

    assert!(seed
        .entries
        .iter()
        .all(|entry| entry.source == EntrySource::Interstitial));
    assert!(seed.consumed_child_issue_ids.is_empty());
}
