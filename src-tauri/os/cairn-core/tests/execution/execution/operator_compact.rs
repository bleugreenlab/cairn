use cairn_core::execution::operator_compact::*;
use cairn_core::execution::operator_compact::{
    db_text_for_test as db_text, tear_down_for_test as tear_down,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

mod tests {
    use super::*;

    async fn seeded(file: &str, script: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(file).await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'ws', 'P', 'P', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES ('job', 'p', 'running', 's1', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('s1', 'job', 'claude', 'open', 1, 1, 1);",
        )
        .await
        .expect("seed a job with an open session");
        db.execute_script(script)
            .await
            .expect("seed the job's state");
        db
    }

    #[tokio::test]
    async fn compact_teardown_refuses_a_claimed_failure_before_touching_live_work() {
        let db = seeded(
            "compact-owned-failure.db",
            "INSERT INTO runs(id, job_id, session_id, status, exit_reason, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'crashed', 'turn_failed', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'job', 1, 'running', 'initial', 1, 1);
             INSERT INTO prompts(id, run_id, job_id, turn_id, questions, created_at)
               VALUES ('q1', 'r1', 'job', 't1', '[]', 1);
             INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id)
               VALUES ('perm1', 'r1', 'job', 'tu1', 'Bash', '{}', 'pending', 1, 't1');",
        ).await;
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(db);
        let state = Arc::new(cairn_core_base::db::DbState::new(
            db.clone(),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    root.path().join("search.db"),
                )
                .unwrap(),
            ),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        crate::execution::arm(&orch);
        let lock = orch.job_launch_lock("job");
        let guard = lock.lock().unwrap();
        let claim = orch.claim_terminal_completion("r1", "t1").unwrap();
        let live = live_work_for_job(&orch, "job").unwrap();
        assert!(
            live.runs.is_empty(),
            "a terminal run still has a claimed running turn"
        );
        tear_down(&orch, &db, "job", live).unwrap_err();
        assert_eq!(
            db_text(&db, "SELECT state FROM turns WHERE id=?1", "t1")
                .unwrap()
                .as_deref(),
            Some("running"),
        );
        assert_eq!(
            db_text(&db, "SELECT exit_reason FROM runs WHERE id=?1", "r1")
                .unwrap()
                .as_deref(),
            Some("turn_failed"),
        );
        assert_eq!(
            db_text(
                &db,
                "SELECT status FROM permission_requests WHERE id=?1",
                "perm1"
            )
            .unwrap()
            .as_deref(),
            Some("pending"),
        );
        assert_eq!(
            db_text(
                &db,
                "SELECT CAST(withdrawn_at AS TEXT) FROM prompts WHERE id=?1",
                "q1"
            )
            .unwrap(),
            None,
        );
        assert_eq!(
            live_work_for_job(&orch, "job").unwrap().counts(),
            LiveWorkCounts {
                turns: 1,
                runs: 0,
                waits: 0,
                permissions: 1,
                questions: 1
            },
        );
        assert_eq!(
            db_text(
                &db,
                "SELECT current_session_id FROM jobs WHERE id=?1",
                "job"
            )
            .unwrap()
            .as_deref(),
            Some("s1"),
        );
        drop(claim);
        drop(guard);
    }

    #[tokio::test]
    async fn compact_refuses_an_unproven_correction_context_before_touching_live_work() {
        let db = seeded(
            "compact-unproven-correction.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'live', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'job', 1, 'running', 'follow_up', 1, 1);
             UPDATE jobs SET current_turn_id = 't1' WHERE id = 'job';
             INSERT INTO job_history_revisions(job_id, revision) VALUES ('job', 1);
             INSERT INTO message_replacements (
                 id, job_id, idempotency_key, request_payload, expected_history_revision,
                 send_generation, target_delivery_id, target_revision, captured_turn_id,
                 old_session_id, replacement_payload, cut_event_id, cut_item_ordinal,
                 continuation, stage, new_session_id, new_turn_id, new_run_id,
                 replacement_event_id, installed_revision, created_at
             ) VALUES ('op', 'job', 'k', '{}', 0, 0, 'd', 0, 't0', 's0', '{}', 'e0', 0,
                       '{}', 'installed', 's1', 't1', 'r1', 'e1', 1, 1);",
        )
        .await;
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(db);
        let state = Arc::new(cairn_core_base::db::DbState::new(
            db.clone(),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    root.path().join("search.db"),
                )
                .unwrap(),
            ),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        crate::execution::arm(&orch);
        orch.process_state
            .register_process(
                "r1".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s1"),
                    Some("job"),
                ),
            )
            .unwrap();
        const SNAPSHOT: &str =
            "SELECT j.current_session_id || '|' || j.current_turn_id || '|' || t.state
                || '|' || r.status || '|' || COALESCE(r.exit_reason, '-') || '|' || h.revision
                || '|' || (SELECT COUNT(*) FROM sessions WHERE job_id = j.id)
                || '|' || (SELECT COUNT(*) FROM runs WHERE job_id = j.id)
                || '|' || (SELECT COUNT(*) FROM turns WHERE job_id = j.id)
                || '|' || (SELECT COUNT(*) FROM events WHERE event_type = 'system:operator_compact')
              FROM jobs j JOIN turns t ON t.id = j.current_turn_id JOIN runs r ON r.id = t.run_id
              JOIN job_history_revisions h ON h.job_id = j.id WHERE j.id = ?1";
        let before = db_text(&db, SNAPSHOT, "job").unwrap();
        assert_eq!(before.as_deref(), Some("s1|t1|running|live|-|1|1|1|1|0"));
        assert!(!live_work_for_job(&orch, "job").unwrap().is_empty());

        let result = compact_job(&orch, "job", None, ColdCompact::Confirmed);

        assert_eq!(
            result.err().as_deref(),
            Some(cairn_core::execution::jobs::replacement::UNPROVEN_COMPACT_REFUSAL)
        );
        assert_eq!(db_text(&db, SNAPSHOT, "job").unwrap(), before);
        assert_eq!(
            orch.process_state.find_process_by_session("s1").as_deref(),
            Some("r1"),
            "the live process is not stopped"
        );
    }

    #[tokio::test]
    async fn a_warm_idle_process_is_not_live_work() {
        let db = seeded(
            "live-work-warm-idle.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'live', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'job', 1, 'yielded', 'initial', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, predecessor_id, created_at, updated_at)
               VALUES ('t2', 's1', 'r1', 'job', 2, 'complete', 'follow_up', 't1', 2, 2);
             UPDATE jobs SET current_turn_id = 't2' WHERE id = 'job';",
        )
        .await;
        let work = LiveWork::for_job(&db, "job").await.expect("read live work");
        assert!(work.is_empty(), "{work:?}");
        assert_eq!(work.jobs, vec!["job".to_string()]);
    }

    #[tokio::test]
    async fn a_yielded_turn_with_a_pending_ask_is_live_work() {
        let db = seeded(
            "live-work-yielded-ask.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'live', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'job', 1, 'yielded', 'initial', 1, 1);
             INSERT INTO prompts(id, run_id, job_id, turn_id, questions, created_at)
               VALUES ('q1', 'r1', 'job', 't1', '[]', 1);
             INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id)
               VALUES ('perm1', 'r1', 'job', 'tu1', 'Bash', '{}', 'pending', 1, 't1');",
        )
        .await;
        let work = LiveWork::for_job(&db, "job").await.expect("read live work");
        assert_eq!(
            work.counts(),
            LiveWorkCounts {
                turns: 1,
                runs: 1,
                waits: 0,
                permissions: 1,
                questions: 1,
            }
        );
    }

    #[tokio::test]
    async fn compact_withdraws_an_independent_queue_card() {
        let db = Arc::new(seeded(
            "compact-independent-queue-card.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'complete', 1, 1);
             INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at)
               VALUES ('queue-card','r1','job','queue-tool','write','{\"kind\":\"authority_request\",\"queue_move_ask\":true}','pending',1);",
        ).await);
        let root = tempfile::tempdir().unwrap();
        let state = Arc::new(cairn_core_base::db::DbState::new(
            db.clone(),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    root.path().join("search.db"),
                )
                .unwrap(),
            ),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        crate::execution::arm(&orch);
        let live = LiveWork::for_job(&db, "job").await.unwrap();
        assert!(live.turns.is_empty());
        let lock = orch.job_launch_lock("job");
        let _guard = lock.lock().unwrap();
        let report = tear_down(&orch, &db, "job", live).unwrap();
        assert_eq!(report.permissions_withdrawn, 1);
        assert_eq!(
            db_text(
                &db,
                "SELECT status FROM permission_requests WHERE id=?1",
                "queue-card"
            )
            .unwrap()
            .as_deref(),
            Some("withdrawn")
        );
    }

    #[tokio::test]
    async fn a_withdrawn_question_is_not_live_work() {
        let db = seeded(
            "live-work-withdrawn-question.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'exited', 1, 1);
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, withdrawn_at, withdrawn_cause)
               VALUES ('q1', 'r1', 'job', '[]', 1, 2, 'operator_compact');",
        )
        .await;
        let work = LiveWork::for_job(&db, "job").await.expect("read live work");
        assert!(work.is_empty(), "{work:?}");
    }
}
