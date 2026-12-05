//! The question_late_answer_resume tests that reach the resource surface; the rest stay in
//! cairn-core's `tests/main/question_late_answer_resume.rs`.

use crate::common;
use crate::question_late_answer_resume_fixtures::*;
use cairn_core::internal::dispatch::dispatch_tool;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The asking job's own `?wait` read hands it the answer, so its boundary does
/// not repeat it. Another job's reader takes nothing: the asker is still untold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_read_by_the_asking_job_takes_the_boundary_delivery() {
    const WAIT: &str = "cairn://p/lateq/1/1/builder/questions/q-1?wait";
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BACKGROUND_MID_TURN).await;
    db.execute(
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                           status, created_at, updated_at)
         SELECT 'job-other', execution_id, issue_id, project_id, 'Other', 'other',
                'running', 1, 1 FROM jobs WHERE id = 'job-1'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at,
                           start_mode)
         SELECT 'run-other', issue_id, project_id, 'job-other', 'live', 1, 1, 'resume'
         FROM runs WHERE id = 'run-1'",
        (),
    )
    .await
    .unwrap();
    let orch = common::orchestrator(&temp, db.clone());
    common::register_recording_process(&orch, "run-1", "session-1");
    answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");
    let cursors = Mutex::new(HashMap::new());

    let foreign = dispatch_tool(&orch, &model_call(Some("run-other"), &[WAIT]), &cursors)
        .await
        .into_inner();
    assert!(
        foreign.content.contains("Option A"),
        "another job reads the answer: {}",
        foreign.content
    );
    assert_eq!(
        pending_answer_rows(&db).await,
        1,
        "and leaves the asker's delivery"
    );

    let own = dispatch_tool(&orch, &model_call(Some("run-1"), &[WAIT]), &cursors)
        .await
        .into_inner();
    assert!(
        own.content.contains("Option A"),
        "the asker reads the answer: {}",
        own.content
    );
    assert!(
        !own.reminders
            .iter()
            .any(|reminder| is_framed_answer(reminder)),
        "the same call's boundary does not repeat it: {:?}",
        own.reminders
    );
    assert_eq!(answers_at_boundary(&orch).await, 0, "nor does a later one");
}
