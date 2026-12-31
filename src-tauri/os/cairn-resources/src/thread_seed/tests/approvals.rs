use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core_base::storage::LocalDb;

use super::{thread_fixture, DAY, NOW, THREAD_JOB};
use crate::thread_seed::children::{
    render_root_children, CensusApproval, ChildSelection, ChildStatus,
};
use crate::thread_seed::compose::compose_thread_seed;

async fn child_with_pending_plan(db: &LocalDb, now: i64, age: i64, deferred: bool) {
    let written = now - age;
    db.execute_script(format!(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
               VALUES ('i-plan','p',23,'Plan the backoff','active','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'));
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e-plan','plan','i-plan','p','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, started_at, created_at, updated_at)
               VALUES ('job-planner','e-plan','i-plan','p','running','planner','Planner',1,1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('a-plan','job-planner','plan','{{}}',1,'plan',0,{written},{written});"
    ))
    .await
    .unwrap();
    if deferred {
        db.execute(
            r#"INSERT INTO ask_conditions (id, ask_kind, ask_id, job_id, issue_id, effect, until_json, created_at)
                   VALUES ('c-plan', 'artifact', 'a-plan', 'job-planner', 'i-plan', 'resurface',
                           '[{"fact":"issue_resolution","issue":"cairn://p/prj/22","resolution":"merged"}]', ?1)"#,
            (written,),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn the_census_marks_a_childs_plan_awaiting_the_reader() {
    let db = thread_fixture("thread-seed-awaiting.db").await;
    let now = NOW + 100 * DAY;
    child_with_pending_plan(&db, now, 3 * DAY + 2 * 3600 + 5 * 60, false).await;
    let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
    assert!(
        seed.content.contains(
            "- `cairn://p/prj/23` **active** · awaiting you · Plan the backoff\n  \
                 Planner ⏸ · plan awaiting you · 3d 2h 5m\n  \
                 confirm cairn://p/prj/23/1/planner/plan\n"
        ),
        "the pending child's census is wrong: {}",
        seed.content
    );
    assert!(!seed.content.contains("Planner ◐"), "{}", seed.content);
}

#[tokio::test]
async fn an_undeferred_approval_older_than_a_week_reads_stale() {
    let db = thread_fixture("thread-seed-stale.db").await;
    let now = NOW + 100 * DAY;
    child_with_pending_plan(&db, now, 12 * DAY + 3 * 3600 + 5 * 60, false).await;
    let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
    assert!(
        seed.content
            .contains("  Planner ⏸ · plan awaiting you · 12d 3h 5m · stale\n"),
        "{}",
        seed.content
    );
}

fn assert_deferred_plan_census(content: &str, age: &str) {
    assert!(
        content.contains(
            "- `cairn://p/prj/23` **active** · deferred until issue cairn://p/prj/22 merged · Plan the backoff\n"
        ),
        "{content}"
    );
    assert!(
        content.contains(&format!(
            "  Planner ⏸ · plan deferred until issue cairn://p/prj/22 merged · {age}\n"
        )),
        "{content}"
    );
    for absent in [
        "awaiting you",
        "confirm cairn://p/prj/23/1/planner/plan",
        "stale",
    ] {
        assert!(!content.contains(absent), "{content}");
    }
}

#[tokio::test]
async fn a_deferred_approval_reads_deferred_not_awaiting_and_is_never_stale() {
    let db = thread_fixture("thread-seed-deferred.db").await;
    let now = NOW + 100 * DAY;
    child_with_pending_plan(&db, now, 72 * DAY, true).await;
    let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
    assert_deferred_plan_census(&seed.content, "72d");
}

#[tokio::test]
async fn a_deferral_whose_cause_came_true_reads_awaiting_the_reader_again() {
    let db = thread_fixture("thread-seed-latched-deferral.db").await;
    let now = NOW + 100 * DAY;
    child_with_pending_plan(&db, now, 3 * DAY + 2 * 3600 + 5 * 60, true).await;
    let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
    assert_deferred_plan_census(&seed.content, "3d 2h 5m");

    db.execute(
        "UPDATE ask_conditions
                SET fired_at = ?1, fired_kind = 'satisfied',
                    fired_reason = 'all clauses hold', delivered_at = ?1
              WHERE id = 'c-plan' AND fired_at IS NULL",
        (now,),
    )
    .await
    .unwrap();
    let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
    assert!(
        seed.content.contains(
            "- `cairn://p/prj/23` **active** · awaiting you · Plan the backoff\n  \
                 Planner ⏸ · plan awaiting you · 3d 2h 5m\n  \
                 confirm cairn://p/prj/23/1/planner/plan\n"
        ),
        "{}",
        seed.content
    );
}

#[tokio::test]
async fn the_threads_root_read_marks_a_deferred_child_as_the_seed_does() {
    let db = thread_fixture("thread-root-deferred.db").await;
    let now = NOW + 100 * DAY;
    child_with_pending_plan(&db, now, 72 * DAY, true).await;
    let content = render_root_children(
        &db,
        &db.thread_id,
        "cairn://p/prj/t/platform",
        ChildSelection::All,
        &WorkObserver::nothing(),
        now,
    )
    .await;
    assert_deferred_plan_census(&content, "72d");
}

#[test]
fn the_census_prioritizes_an_undeferred_approval_over_a_deferred_one() {
    let deferred = CensusApproval {
        node: "Planner".into(),
        what: "plan".into(),
        approver: None,
        artifact_uri: "cairn://p/prj/23/1/planner/plan".into(),
        pending_since: NOW,
        deferred_until: Some("issue cairn://p/prj/22 merged".into()),
    };
    let undeferred = CensusApproval {
        node: "Builder".into(),
        what: "create-pr".into(),
        artifact_uri: "cairn://p/prj/23/1/builder/create-pr".into(),
        deferred_until: None,
        ..deferred.clone()
    };
    let mut child = ChildStatus {
        uri: "cairn://p/prj/23".into(),
        title: "Plan the backoff".into(),
        status: "active".into(),
        child_progress: None,
        nodes: vec![],
        failures: vec![],
        pr: None,
        open_merge_requests: Vec::new(),
        armed_merges: Vec::new(),
        checks: vec![],
        unanswered_questions: 0,
        last_activity_at: None,
        resolved_at: None,
        done_report: None,
        held: vec![],
        wont_start: vec![],
        approvals: vec![deferred, undeferred],
        missing_outputs: vec![],
    };
    assert_eq!(
        child.census_line(),
        "- `cairn://p/prj/23` **active** · awaiting you · Plan the backoff\n"
    );
    child.approvals[1].deferred_until = Some("issue cairn://p/prj/24 merged".into());
    assert_eq!(
        child.census_line(),
        "- `cairn://p/prj/23` **active** · deferred until issue cairn://p/prj/22 merged · Plan the backoff\n"
    );
}

#[tokio::test]
async fn an_approval_owed_to_a_parent_issue_names_it() {
    let db = thread_fixture("thread-seed-parent-approver.db").await;
    let now = NOW + 100 * DAY;
    child_with_pending_plan(&db, now, 3600, false).await;
    db.execute(
        "UPDATE issues SET parent_issue_id = 'i-open' WHERE id = 'i-plan'",
        (),
    )
    .await
    .unwrap();
    let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
    assert!(
        seed.content
            .contains("- `cairn://p/prj/23` **active** · awaiting prj/21 · Plan the backoff\n  Planner ⏸ · plan awaiting prj/21 · 1h\n"),
        "{}",
        seed.content
    );
    assert!(
        !seed.content.contains("confirm cairn://p/prj/23"),
        "{}",
        seed.content
    );
}
