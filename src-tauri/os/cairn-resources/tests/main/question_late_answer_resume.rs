//! The question_late_answer_resume tests that reach the resource surface; the rest stay in
//! cairn-core's `tests/main/question_late_answer_resume.rs`.

use crate::common;
use crate::question_late_answer_resume_fixtures::*;
use cairn_mcp::dispatch::dispatch_tool;
use std::sync::Arc;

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

    let foreign = dispatch_tool(&orch, &model_call(Some("run-other"), &[WAIT]))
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

    let own = dispatch_tool(&orch, &model_call(Some("run-1"), &[WAIT]))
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

/// Tests that ran in cairn-core's integration binary until the callback
/// handlers they reach moved to cairn-mcp.
mod callback_surface {
    use crate::common;
    use crate::question_late_answer_resume_fixtures::*;
    use crate::question_late_answer_resume_fixtures::{
        delivered_text, late_answer_host, prompt_response_turns, BACKGROUND_HELD,
    };
    use cairn_common::identity::AppearanceTransport;
    use cairn_core::internal::authorization::permission::record_permission_response;
    use cairn_core::internal::authorization::prompts::answer_prompt_id;
    use cairn_core::internal::runs::host_wait_successor::HostWaitContinuation;
    use cairn_core::internal::runs::host_wait_successor::HostWaitSuccessor;
    use cairn_core::internal::storage::LocalDb;
    use cairn_core::messages::delivery::nudge_job_for_urgency;
    use cairn_core::messages::queued::Delivery;
    use cairn_core::turns::queries::ResolutionProvenance;
    use cairn_db::turso::params;
    use cairn_mcp::dispatch::dispatch_tool;
    use std::sync::Arc;

    /// An operator answers while the asker is running: the answer is recorded, no
    /// turn is minted, and the asker's next tool boundary carries it exactly once,
    /// however often the answer is replayed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_to_an_open_turn_reaches_its_next_tool_boundary_once() {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        seed_question(&db, &BACKGROUND_MID_TURN).await;
        let orch = common::orchestrator(&temp, db.clone());
        let delivered = common::register_recording_process(&orch, "run-1", "session-1");

        answer_q1(&orch, "Option A")
            .await
            .expect("the answer applies");
        assert_eq!(
            pending_answer_rows(&db).await,
            1,
            "one row, keyed by the prompt"
        );

        let replay = answer_q1(&orch, "Option A")
            .await
            .expect("a replay applies");
        assert!(replay.duplicate);
        assert_eq!(replay.continuation, None);
        assert_eq!(
            pending_answer_rows(&db).await,
            1,
            "a replay queues nothing more"
        );

        let output = dispatch_tool(&orch, &model_call(Some("run-1"), &[]))
            .await
            .into_inner();
        let carried: Vec<_> = output
            .reminders
            .iter()
            .filter(|reminder| is_framed_answer(reminder))
            .collect();
        assert_eq!(
            carried.len(),
            1,
            "the boundary carries it: {:?}",
            output.reminders
        );
        assert!(
            carried[0].contains("Option A"),
            "with the answer: {}",
            carried[0]
        );

        assert_eq!(answers_at_boundary(&orch).await, 0, "never a second time");
        answer_q1(&orch, "Option A")
            .await
            .expect("a late replay applies");
        assert_eq!(
            answers_at_boundary(&orch).await,
            0,
            "a late replay redelivers nothing"
        );

        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM turns WHERE start_reason = 'prompt_response'"
            )
            .await,
            0,
            "no turn is minted"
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
            delivered_text(&delivered).trim().is_empty(),
            "nothing is prompted"
        );
    }

    /// A background question asked before non-blocking asks stopped storing their
    /// call id, as the live specimen on cairn/6070 was: the stored id must not make
    /// its answer read as a blocking call's result while its turn is still open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_open_turn_carries_the_answer_of_a_question_that_stored_its_call() {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        seed_question(
            &db,
            &Asked {
                turn_state: "running",
                tool_use_id: Some("exec-q"),
                background: false,
            },
        )
        .await;
        let orch = common::orchestrator(&temp, db.clone());
        common::register_recording_process(&orch, "run-1", "session-1");

        let outcome = answer_q1(&orch, "Option A")
            .await
            .expect("the answer applies");

        assert_eq!(
            outcome.continuation,
            Some(HostWaitContinuation::AtNextToolBoundary)
        );
        assert_eq!(answers_at_boundary(&orch).await, 1);
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
            )
            .await,
            0,
            "its call already returned, so no synthetic result"
        );
    }

    /// A turn that ends before any tool boundary leaves the answer pending, and the
    /// job's next resume claims it: it is never stranded on a turn that ended.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_outlives_a_turn_that_ends_before_its_next_tool_boundary() {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        seed_question(&db, &BACKGROUND_MID_TURN).await;
        let orch = common::orchestrator(&temp, db.clone());
        let delivered = common::register_recording_process(&orch, "run-1", "session-1");
        answer_q1(&orch, "Option A")
            .await
            .expect("the answer applies");

        db.execute(
            "UPDATE turns SET state = 'complete' WHERE id = 'turn-ask'",
            (),
        )
        .await
        .unwrap();
        orch.process_state.transition_to_warm("run-1");

        assert_eq!(
            answers_at_boundary(&orch).await,
            0,
            "an ended turn claims nothing"
        );
        assert_eq!(
            pending_answer_rows(&db).await,
            1,
            "the row waits for the resume claim"
        );

        nudge_job_for_urgency(&orch, "job-1", Delivery::Steer).expect("the job resumes");

        assert_eq!(
            delivered_text(&delivered).matches("):").count(),
            1,
            "the resume delivers the framed answer once: {}",
            delivered_text(&delivered)
        );
        assert_eq!(pending_answer_rows(&db).await, 0, "the row is claimed");
    }

    /// A pending permission raised by the turn that asked, which that turn yielded to.
    async fn raise_permission_on_asking_turn(db: &LocalDb) {
        db.execute(
        "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input,
                                         status, created_at, turn_id, uri_segment)
         VALUES ('perm-row-1', 'run-1', 'job-1', 'toolu-perm', 'run',
                 '{\"kind\":\"shell\",\"verb\":\"run\",\"descriptor\":\"x\",\"summary\":\"s\",\"request\":{\"cwd\":\"/wt\",\"tool\":\"run\",\"payload\":{},\"tool_use_id\":\"toolu-perm\"}}',
                 'pending', 1, 'turn-ask', 'perm-1')",
        (),
    )
    .await
    .unwrap();
        db.execute(
            "UPDATE turns SET yield_reason = 'permission' WHERE id = 'turn-ask'",
            (),
        )
        .await
        .unwrap();
    }

    async fn passive_answer_rows(db: &LocalDb) -> i64 {
        count(
            db,
            "SELECT COUNT(*) FROM queued_messages
         WHERE id = 'prompt-1' AND delivery = 'passive' AND delivered_at IS NULL",
        )
        .await
    }

    /// The operator answers a background question while the same turn waits inline
    /// on a permission. The answer takes nothing from the permission: no turn is
    /// minted, the permission still mints its own successor, and the answer reaches
    /// the asker once that successor is running.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_background_answer_leaves_the_turn_to_the_permission_holding_it() {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        seed_question(&db, &BACKGROUND_HELD).await;
        raise_permission_on_asking_turn(&db).await;
        let orch = common::orchestrator(&temp, db.clone());
        let delivered = common::register_recording_process(&orch, "run-1", "session-1");
        orch.process_state.yield_for_host("run-1", "turn-ask");

        let outcome = answer_q1(&orch, "Option A")
            .await
            .expect("the answer applies");

        assert_eq!(
            outcome.continuation,
            Some(HostWaitContinuation::AfterCurrentWait)
        );
        assert!(
            prompt_response_turns(&db).await.is_empty(),
            "no turn is minted"
        );
        assert_eq!(passive_answer_rows(&db).await, 1);

        // Nothing that nudges this job later may resume it around the permission.
        nudge_job_for_urgency(&orch, "job-1", Delivery::Steer).expect("the nudge is safe");
        assert_eq!(count(&db, "SELECT COUNT(*) FROM turns").await, 1);
        assert!(
            delivered_text(&delivered).trim().is_empty(),
            "nothing is prompted"
        );
        assert_eq!(passive_answer_rows(&db).await, 1);

        let permission = record_permission_response(
            &db,
            "perm-row-1",
            "allowed",
            r#"{"behavior":"allow"}"#,
            100,
        )
        .await
        .unwrap();
        let Some(HostWaitSuccessor::Successor {
            turn_id,
            inserted: true,
            ..
        }) = permission.successor
        else {
            panic!(
                "the permission keeps its own successor: {:?}",
                permission.successor
            );
        };
        db.execute(
            "UPDATE turns SET state = 'running', run_id = 'run-1' WHERE id = ?1",
            params![turn_id.as_str()],
        )
        .await
        .unwrap();
        orch.process_state.begin_turn("run-1", &turn_id);

        assert_eq!(
            answers_at_boundary(&orch).await,
            1,
            "it arrives once running"
        );
        assert_eq!(answers_at_boundary(&orch).await, 0, "and only once");
    }

    /// The same with no inline waiter: the turn is durably parked. Deliberately no
    /// resume around the wait, which keeps its turn; the answer rides its resume.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_background_answer_never_resumes_around_a_durable_park() {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        seed_question(&db, &BACKGROUND_HELD).await;
        raise_permission_on_asking_turn(&db).await;
        let (orch, delivered) = late_answer_host(&temp, db.clone());

        let outcome = answer_q1(&orch, "Option A")
            .await
            .expect("the answer applies");

        assert_eq!(
            outcome.continuation,
            Some(HostWaitContinuation::AfterCurrentWait)
        );
        assert!(
            prompt_response_turns(&db).await.is_empty(),
            "no turn is minted"
        );
        nudge_job_for_urgency(&orch, "job-1", Delivery::Steer).expect("the nudge is safe");
        assert_eq!(count(&db, "SELECT COUNT(*) FROM turns").await, 1);
        assert!(
            delivered_text(&delivered).trim().is_empty(),
            "nothing is prompted"
        );
        assert_eq!(passive_answer_rows(&db).await, 1);
    }

    const ANSWERING_NODE: &str = "cairn://p/lateq/execution";

    async fn assert_answer_author_delivery(operator: bool, resume: bool) {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        seed_question(&db, &BACKGROUND_MID_TURN).await;
        let orch = common::orchestrator(&temp, db.clone());
        let delivered = common::register_recording_process(&orch, "run-1", "session-1");
        let provenance = if operator {
            ResolutionProvenance::new(AppearanceTransport::AuthenticatedDesktop, None)
        } else {
            ResolutionProvenance::new(
                AppearanceTransport::ResourcePatch,
                Some(
                    serde_json::json!({
                        "kind": "agent", "node": ANSWERING_NODE, "run_id": null
                    })
                    .to_string(),
                ),
            )
        };
        answer_prompt_id(&orch, "prompt-1", answer("Author sentinel"), provenance)
            .await
            .unwrap();
        let text = if resume {
            db.execute(
                "UPDATE turns SET state = 'complete' WHERE id = 'turn-ask'",
                (),
            )
            .await
            .unwrap();
            orch.process_state.transition_to_warm("run-1");
            nudge_job_for_urgency(&orch, "job-1", Delivery::Steer).unwrap();
            assert_eq!(
            db.query_text("SELECT start_reason FROM turns WHERE job_id = 'job-1' ORDER BY sequence DESC LIMIT 1", ())
                .await.unwrap().as_deref(),
            Some("follow_up"),
            "an answer resumes as a follow-up turn",
        );
            let delivered = delivered_text(&delivered);
            let envelope: serde_json::Value = serde_json::from_str(delivered.trim()).unwrap();
            envelope["message"]["content"].as_str().unwrap().to_string()
        } else {
            dispatch_tool(&orch, &model_call(Some("run-1"), &[]))
                .await
                .into_inner()
                .reminders
                .join("\n\n")
        };
        let author = if operator {
            "The operator"
        } else {
            ANSWERING_NODE
        };
        assert!(text.contains(&format!("{author} answered your question cairn://p/lateq/1/1/builder/questions/q-1 (\"Which approach?\"):")), "{text}");
        assert!(text.contains("Author sentinel"), "{text}");
        assert_eq!(pending_answer_rows(&db).await, 0);
        assert_eq!(count(&db,
        "SELECT COUNT(*) FROM events WHERE event_type = 'user' AND data LIKE '%Author sentinel%'"
    ).await, 0, "an answer is not an operator-authored chat message");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn answer_author_operator_at_tool_boundary() {
        assert_answer_author_delivery(true, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn answer_author_node_at_tool_boundary() {
        assert_answer_author_delivery(false, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn answer_author_operator_on_resume_claim() {
        assert_answer_author_delivery(true, true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn answer_author_node_on_resume_claim() {
        assert_answer_author_delivery(false, true).await;
    }
}
