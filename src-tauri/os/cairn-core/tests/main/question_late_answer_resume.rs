//! Late question answers that resume their asker, as cairn-core sees them; the
//! tests that reach the resource surface live in cairn-resources' `tests/main`.
//! Both seed questions and answers through `question_late_answer_resume_fixtures`.

use crate::common;
use crate::question_late_answer_resume_fixtures::*;
use crate::question_late_answer_resume_fixtures::{
    delivered_text, late_answer_host, prompt_response_turns, BACKGROUND_HELD,
};

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::host_wait_successor::HostWaitContinuation;
use cairn_core::internal::storage::{LocalDb, RowExt};

use cairn_db::turso::params;
use std::sync::Arc;
const BLOCKING: Asked = Asked {
    turn_state: "yielded",
    tool_use_id: Some("toolu-q"),
    background: false,
};

/// Running turns with zero events that no live process is serving.
async fn stranded_running_turns(orch: &Orchestrator, db: &LocalDb) -> Vec<String> {
    let candidates = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT t.id, t.run_id FROM turns t WHERE t.state = 'running'
                         AND NOT EXISTS (SELECT 1 FROM events e WHERE e.turn_id = t.id)",
                        (),
                    )
                    .await?;
                let mut turns = Vec::new();
                while let Some(row) = rows.next().await? {
                    turns.push((row.text(0)?, row.opt_text(1)?));
                }
                Ok(turns)
            })
        })
        .await
        .unwrap();
    candidates
        .into_iter()
        .filter(|(turn_id, run_id)| {
            run_id.as_deref().is_none_or(|run_id| {
                orch.process_state.get_current_turn_id(run_id).as_deref() != Some(turn_id.as_str())
            })
        })
        .map(|(turn_id, _)| turn_id)
        .collect()
}
/// A turn on the asking turn's job, as something other than the answer left it.
async fn insert_turn(
    db: &LocalDb,
    id: &str,
    sequence: i64,
    state: &str,
    start_reason: &str,
    predecessor: Option<&str>,
) {
    db.execute(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, predecessor_id, state,
                            start_reason, created_at, updated_at)
         VALUES (?1, 'session-1', 'run-1', 'job-1', ?2, ?3, ?4, ?5, 2, 2)",
        params![id, sequence, predecessor, state, start_reason],
    )
    .await
    .unwrap();
    if state == "running" || state == "pending" {
        db.execute(
            "UPDATE jobs SET current_turn_id = ?1 WHERE id = 'job-1'",
            params![id],
        )
        .await
        .unwrap();
    }
}
/// The positive witness: a blocking question answered after its inline budget
/// resumes the job into exactly one `prompt_response` successor, started on
/// the warm run and served by its process, with the answer stored in place as
/// the waiting call's `tool_result` and no visible user event.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_question_answer_resumes_into_its_successor() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BLOCKING).await;
    let (orch, delivered) = late_answer_host(&temp, db.clone());

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    assert_eq!(outcome.continuation, Some(HostWaitContinuation::Driven));
    let successors = prompt_response_turns(&db).await;
    assert_eq!(successors.len(), 1, "exactly one successor: {successors:?}");
    let (turn_id, state, run_id, _) = &successors[0];
    assert_eq!(state, "running", "the successor is started");
    assert_eq!(run_id.as_deref(), Some("run-1"), "on the warm run");
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1").as_deref(),
        Some(turn_id.as_str()),
        "the warm process serves the successor"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        1,
        "the answer is stored as the waiting call's result"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type IN ('user', 'user:continuation')"
        )
        .await,
        0,
        "no visible user event"
    );
    assert!(
        delivered_text(&delivered).contains("Option A"),
        "the warm process is prompted with the answer"
    );
    assert!(stranded_running_turns(&orch, &db).await.is_empty());
}
/// Specimens #1 and #2 on this issue: the asking turn was already continued by
/// a running follow-up when the answer arrived. The answer is applied, the
/// follow-up is not adopted, and the answer is queued for the job's next
/// boundary. On the base the follow-up was adopted as the answer's successor
/// and the write failed with `Failed to resume prompt response` after the
/// answer had committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answer_with_a_foreign_successor_queues_and_reports_applied() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BLOCKING).await;
    insert_turn(
        &db,
        "turn-follow",
        2,
        "running",
        "follow_up",
        Some("turn-ask"),
    )
    .await;
    let (orch, _delivered) = late_answer_host(&temp, db.clone());
    orch.process_state.begin_turn("run-1", "turn-follow");

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    assert_eq!(outcome.continuation, Some(HostWaitContinuation::Queued));
    assert!(
        prompt_response_turns(&db).await.is_empty(),
        "no prompt_response turn is minted"
    );
    assert_eq!(
        db.query_text("SELECT state FROM turns WHERE id = 'turn-follow'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("running"),
        "the follow-up is left to its own launch"
    );
    let queued = db
        .query_text(
            "SELECT content FROM queued_messages WHERE id = 'prompt-1'",
            (),
        )
        .await
        .unwrap()
        .expect("one queued message keyed by the prompt");
    assert!(
        queued.contains("answered your question cairn://")
            && queued.contains("/questions/q-1 (")
            && queued.contains("):")
            && queued.contains("Option A"),
        "{queued}"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM queued_messages").await, 1);
}
/// A sibling launch (a steer adopting the pending head, or an earlier answer
/// from the same turn) already started the answer's successor when its driver
/// runs. Only a still-pending successor enters the launch funnel; this one is
/// left running and the answer is queued for its next boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answer_whose_successor_was_started_early_queues() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BLOCKING).await;
    insert_turn(
        &db,
        "turn-early",
        2,
        "running",
        "prompt_response",
        Some("turn-ask"),
    )
    .await;
    let (orch, delivered) = late_answer_host(&temp, db.clone());
    orch.process_state.begin_turn("run-1", "turn-early");

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    assert_eq!(outcome.continuation, Some(HostWaitContinuation::Queued));
    assert_eq!(
        prompt_response_turns(&db).await,
        vec![(
            "turn-early".to_string(),
            "running".to_string(),
            Some("run-1".to_string()),
            None
        )],
        "nothing is minted and the running successor is not cancelled"
    );
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1").as_deref(),
        Some("turn-early"),
        "its process still serves it"
    );
    assert!(
        delivered_text(&delivered).trim().is_empty(),
        "the answer is not pushed into the process mid-turn"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queued_messages WHERE id = 'prompt-1'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM prompts WHERE id = 'prompt-1' AND resume_error IS NOT NULL"
        )
        .await,
        0,
        "a queued answer records no refusal"
    );
}
/// When the job refuses to continue (here its session closed), the minted
/// successor is settled `question_resume_refused`, the refusal is recorded on
/// the question, and the answer is still reported as applied. On the base the
/// successor stayed `pending` as the job's current turn and the write failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_question_resume_settles_the_successor_and_records_why() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BLOCKING).await;
    db.execute(
        "UPDATE sessions SET status = 'closed', terminal_reason = 'issue_closed' WHERE id = 'session-1'",
        (),
    )
    .await
    .unwrap();
    let (orch, delivered) = late_answer_host(&temp, db.clone());

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    let Some(HostWaitContinuation::Refused { reason }) = outcome.continuation.clone() else {
        panic!("the resume is refused: {outcome:?}");
    };
    let successors = prompt_response_turns(&db).await;
    assert_eq!(successors.len(), 1, "{successors:?}");
    assert_eq!(
        (successors[0].1.as_str(), successors[0].3.as_deref()),
        ("cancelled", Some("question_resume_refused"))
    );
    let resume_error = db
        .query_text("SELECT resume_error FROM prompts WHERE id = 'prompt-1'", ())
        .await
        .unwrap();
    assert_eq!(resume_error.as_deref(), Some(reason.as_str()));
    assert!(
        db.query_text("SELECT response FROM prompts WHERE id = 'prompt-1'", ())
            .await
            .unwrap()
            .is_some(),
        "the answer itself stands"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM turns WHERE state IN ('pending', 'running')"
        )
        .await,
        0,
        "no turn is left live"
    );
    assert!(
        delivered_text(&delivered).trim().is_empty(),
        "nothing was prompted"
    );
}
/// A launch that starts the successor and then fails to deliver its prompt (a
/// warm process whose stdin is broken) unwinds it as `question_resume_refused`
/// before releasing the job's launch lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_launch_that_fails_to_deliver_unwinds_its_successor() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BLOCKING).await;
    let orch = common::orchestrator(&temp, db.clone());
    common::register_broken_process(&orch, "run-1", "session-1");
    orch.process_state.transition_to_warm("run-1");

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    assert!(
        matches!(
            outcome.continuation,
            Some(HostWaitContinuation::Refused { .. })
        ),
        "{outcome:?}"
    );
    let successors = prompt_response_turns(&db).await;
    assert_eq!(successors.len(), 1, "{successors:?}");
    assert_eq!(
        (
            successors[0].1.as_str(),
            successors[0].2.as_deref(),
            successors[0].3.as_deref()
        ),
        ("cancelled", Some("run-1"), Some("question_resume_refused")),
        "the launch started the successor on the warm run, then unwound it"
    );
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1"),
        None,
        "the process does not read as serving a turn it never received"
    );
    assert!(
        db.query_text("SELECT resume_error FROM prompts WHERE id = 'prompt-1'", ())
            .await
            .unwrap()
            .is_some(),
        "the refusal is on the question"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM queued_messages").await, 0);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM turns WHERE state = 'running'").await,
        0
    );
}
/// The inline waiter can wake on the broadcast and leave `AwaitingHost` before
/// the answer path looks. The answer snapshots the wait before it broadcasts,
/// so the inline answer is never also resumed on the slow path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_waiter_snapshot_precedes_broadcast() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BLOCKING).await;
    let orch = common::orchestrator(&temp, db.clone());
    let delivered = common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.yield_for_host("run-1", "turn-ask");

    // The inline waiter: on its answer it takes the turn back at once.
    let mut rx = orch.prompt_responses.subscribe();
    let waiter_orch = orch.clone();
    let waiter = std::thread::spawn(move || {
        let (prompt_id, _) = rx.blocking_recv().expect("the answer is broadcast");
        assert_eq!(prompt_id, "prompt-1");
        waiter_orch.process_state.begin_turn("run-1", "turn-ask");
    });

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");
    waiter.join().unwrap();

    assert_eq!(
        outcome.continuation, None,
        "the inline waiter owns the answer"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        0,
        "no slow-path tool_result beside the inline result"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM queued_messages").await, 0);
    assert!(
        delivered_text(&delivered).trim().is_empty(),
        "no slow-path prompt"
    );
}
/// A second answer to an answered question changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_question_answer_mints_nothing() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BLOCKING).await;
    let (orch, _delivered) = late_answer_host(&temp, db.clone());

    answer_q1(&orch, "Option A")
        .await
        .expect("the first answer applies");
    let turns = count(&db, "SELECT COUNT(*) FROM turns").await;
    let results = count(
        &db,
        "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'",
    )
    .await;

    let second = answer_q1(&orch, "Option B")
        .await
        .expect("a duplicate is not an error");

    assert!(second.duplicate);
    assert_eq!(second.continuation, None);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM turns").await, turns);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        results
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM queued_messages").await, 0);
}
/// A non-blocking question answered while the turn that asked it is still
/// running. The answer is recorded and nothing is minted, resumed, or
/// interrupted: that open turn takes the answer at its next tool boundary. On
/// the base this failed inside the
/// answer transaction (`predecessor turn ... is in non-terminal state`),
/// rolling the answer back and returning a database error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_question_answered_mid_turn_mints_nothing() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BACKGROUND_MID_TURN).await;
    let orch = common::orchestrator(&temp, db.clone());
    let delivered = common::register_recording_process(&orch, "run-1", "session-1");

    let outcome = answer_q1(&orch, "Option A").await;

    let outcome = outcome.expect("the answer is applied");
    assert_eq!(
        outcome.continuation,
        Some(HostWaitContinuation::AtNextToolBoundary),
        "nothing resumes; the open turn carries the answer"
    );
    assert!(
        db.query_text("SELECT response FROM prompts WHERE id = 'prompt-1'", ())
            .await
            .unwrap()
            .is_some(),
        "the answer is recorded"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM turns WHERE start_reason = 'prompt_response'"
        )
        .await,
        0,
        "no successor is minted for an open turn"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM turns WHERE id = 'turn-ask' AND state = 'running'"
        )
        .await,
        1,
        "the asking turn is not interrupted"
    );
    assert!(
        String::from_utf8_lossy(&delivered.lock().unwrap())
            .trim()
            .is_empty(),
        "nothing is prompted"
    );
}

/// A blocking ask whose yield failed leaves its turn open with its own inline
/// waiter. The waiter takes the answer itself, so no row repeats it at the tool
/// boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_waiter_on_an_open_turn_takes_the_answer_alone() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(
        &db,
        &Asked {
            turn_state: "running",
            tool_use_id: Some("toolu-q"),
            background: false,
        },
    )
    .await;
    let orch = common::orchestrator(&temp, db.clone());
    common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.yield_for_host("run-1", "turn-ask");

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    assert_eq!(
        outcome.continuation, None,
        "the inline waiter owns the answer"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM queued_messages").await, 0);
}

/// Once the wait that held the turn has moved on and its successor finished, the
/// turn only reads as yielded. Nothing is holding it, so the answer must still
/// reach an idle job: it takes the waking queue path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_background_answer_after_the_wait_moved_on_takes_the_waking_queue() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BACKGROUND_HELD).await;
    insert_turn(
        &db,
        "turn-after",
        2,
        "complete",
        "permission_response",
        Some("turn-ask"),
    )
    .await;
    let (orch, _delivered) = late_answer_host(&temp, db.clone());

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    assert_eq!(outcome.continuation, Some(HostWaitContinuation::Queued));
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queued_messages WHERE id = 'prompt-1' AND delivery = 'queue'"
        )
        .await,
        1
    );
    assert!(prompt_response_turns(&db).await.is_empty());
}
/// A sibling blocking question's pending successor is that answer's to start, and
/// its inline waiter belongs to that answer too. A background answer neither
/// drives the turn nor mistakes that waiter for its own: it queues.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_background_answer_never_drives_a_siblings_successor() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BACKGROUND_HELD).await;
    insert_turn(
        &db,
        "turn-sibling",
        2,
        "pending",
        "prompt_response",
        Some("turn-ask"),
    )
    .await;
    let orch = common::orchestrator(&temp, db.clone());
    let delivered = common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.yield_for_host("run-1", "turn-ask");

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    assert_eq!(outcome.continuation, Some(HostWaitContinuation::Queued));
    assert_eq!(
        prompt_response_turns(&db).await,
        vec![(
            "turn-sibling".to_string(),
            "pending".to_string(),
            Some("run-1".to_string()),
            None
        )],
        "the sibling's successor is untouched"
    );
    assert!(
        delivered_text(&delivered).trim().is_empty(),
        "nothing is prompted"
    );
}
/// A Codex approval waits inline without yielding its turn. A background answer
/// on that open turn is not the waiter's, so it still takes the steer row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_background_answer_on_an_open_turn_another_wait_holds_still_reaches_the_boundary() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BACKGROUND_MID_TURN).await;
    let orch = common::orchestrator(&temp, db.clone());
    common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.yield_for_host("run-1", "turn-ask");

    let outcome = answer_q1(&orch, "Option A")
        .await
        .expect("the answer applies");

    assert_eq!(
        outcome.continuation,
        Some(HostWaitContinuation::AtNextToolBoundary)
    );
    assert_eq!(pending_answer_rows(&db).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answer_author_is_not_a_composer_draft() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_question(&db, &BACKGROUND_MID_TURN).await;
    let orch = common::orchestrator(&temp, db.clone());
    common::register_recording_process(&orch, "run-1", "session-1");
    answer_q1(&orch, "not a draft").await.unwrap();
    assert!(
        cairn_core::messages::queued::list_pending_for_job(&db, "job-1")
            .unwrap()
            .is_empty(),
        "answers must not appear as editable composer chips"
    );
    assert_eq!(pending_answer_rows(&db).await, 1, "hidden, not discarded");
}
