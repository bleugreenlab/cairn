use cairn_core_base::storage::RowExt;

async fn durable(
    env: &cairn_core::internal::execution::gates::sweep::testing::Env,
) -> (String, String) {
    env.db
        .query_one(
            "SELECT (SELECT status FROM jobs WHERE id = 'coord'),
                        (SELECT GROUP_CONCAT(id || ':' || state) FROM turns WHERE job_id = 'coord')",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn a_running_label_reads_as_the_work_this_host_can_see() {
    let env =
        cairn_core::internal::execution::gates::sweep::testing::env("node-stopped-work.db").await;
    let page = || super::read_node(&env.orch, "prj", 9, 1, "coordinator", false);
    env.db
        .execute_script(
            "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                   VALUES('sess', 'coord', 'open', 1, 1);
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                                   end_reason, started_at, ended_at, created_at, updated_at)
                   VALUES('t-coord', 'sess', 'run-coord', 'coord', 1, 'interrupted', 'initial',
                          'crash', 1, 2, 1, 2);
                 UPDATE jobs SET current_turn_id = 't-coord' WHERE id = 'coord';
                 UPDATE runs SET status = 'crashed', session_id = 'sess' WHERE id = 'run-coord';",
        )
        .await
        .unwrap();
    let before = durable(&env).await;
    page().await.unwrap();

    env.db
        .execute_script("UPDATE turns SET state = 'running', end_reason = NULL, ended_at = NULL WHERE id = 't-coord';")
        .await
        .unwrap();
    page().await.unwrap();

    env.db
        .execute_script("UPDATE runs SET status = 'live', updated_at = 5 WHERE id = 'run-coord';")
        .await
        .unwrap();
    page().await.unwrap();

    env.orch
        .process_state
        .register_process(
            "run-coord".into(),
            cairn_core::internal::agent_process::process::RunHandle::test_handle(
                Some("sess"),
                Some("coord"),
            ),
        )
        .unwrap();
    page().await.unwrap();

    let (status, turns) = durable(&env).await;
    assert_eq!(status, before.0, "no read relabelled the job");
    assert_eq!(turns, "t-coord:running", "no read added or ended a turn");
}

#[tokio::test]
async fn a_node_that_ended_on_a_cut_turn_says_so() {
    const LINE: &str = "Its last turn did not end by itself";
    let env = cairn_core::internal::execution::gates::sweep::testing::env("node-cut-turn.db").await;
    let page = || super::read_node(&env.orch, "prj", 9, 1, "coordinator", false);
    let tree = || {
        super::super::issue::read_issue_with_sections(
            &env.db,
            &env.db,
            std::slice::from_ref(&env.db),
            "prj",
            9,
            String::new(),
        )
    };
    env.db
        .execute_script(
            "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                   VALUES('sess', 'coord', 'open', 1, 1);
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                                   end_reason, started_at, ended_at, created_at, updated_at)
                   VALUES('t-cut', 'sess', 'run-coord', 'coord', 1, 'interrupted', 'initial',
                          'watchdog_recovery', 1, 2, 1, 2);
                 UPDATE jobs SET current_turn_id = 't-cut', status = 'complete', completed_at = 3
                  WHERE id = 'coord';
                 UPDATE runs SET status = 'exited', session_id = 'sess' WHERE id = 'run-coord';",
        )
        .await
        .unwrap();
    let cut = page().await.unwrap();
    assert!(cut.contains(LINE), "{cut}");
    let listed = tree().await.unwrap();
    assert!(listed.contains(" cut]"), "{listed}");

    env.db
        .execute_script(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                                   end_reason, predecessor_id, started_at, ended_at,
                                   created_at, updated_at)
                   VALUES('t-refused', 'sess', 'run-coord', 'coord', 2, 'cancelled', 'follow_up',
                          'launch_refused', 't-cut', 3, 3, 3, 3);
                 UPDATE jobs SET current_turn_id = 't-refused' WHERE id = 'coord';",
        )
        .await
        .unwrap();
    let refused = page().await.unwrap();
    assert!(refused.contains(LINE), "{refused}");
    let listed = tree().await.unwrap();
    assert!(listed.contains(" cut]"), "{listed}");

    env.db
        .execute_script(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                                   started_at, ended_at, created_at, updated_at)
                   VALUES('t-next', 'sess', 'run-coord', 'coord', 3, 'complete', 'follow_up',
                          4, 5, 4, 5);
                 UPDATE jobs SET current_turn_id = 't-next' WHERE id = 'coord';",
        )
        .await
        .unwrap();
    let continued = page().await.unwrap();
    assert!(!continued.contains(LINE), "{continued}");
    assert!(!tree().await.unwrap().contains(" cut]"));
}

#[tokio::test]
async fn a_running_task_reads_as_the_work_this_host_can_see() {
    let env =
        cairn_core::internal::execution::gates::sweep::testing::env("task-stopped-work.db").await;
    env.db
        .execute_script(
            "INSERT INTO jobs(id, execution_id, parent_job_id, project_id, issue_id, node_name,
                                  uri_segment, status, current_session_id, created_at, updated_at)
                   VALUES('scout', 'ep', 'coord', 'p', 'ip', 'Scout', 'scout', 'running',
                          'scout-sess', 1, 1);
                 INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                   VALUES('scout-sess', 'scout', 'open', 1, 1);
                 INSERT INTO runs(id, project_id, job_id, issue_id, session_id, status,
                                  created_at, updated_at)
                   VALUES('scout-run', 'p', 'scout', 'ip', 'scout-sess', 'crashed', 1, 2);
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                                   end_reason, started_at, ended_at, created_at, updated_at)
                   VALUES('scout-turn', 'scout-sess', 'scout-run', 'scout', 1, 'interrupted',
                          'initial', 'crash', 1, 2, 1, 2);
                 UPDATE jobs SET current_turn_id = 'scout-turn' WHERE id = 'scout';",
        )
        .await
        .unwrap();
    let read = || async {
        let observer =
            cairn_core::internal::execution::jobs::liveness::WorkObserver::read(&env.orch)
                .await
                .unwrap();
        super::read_task(
            &env.db,
            &env.orch.launch_admission_waits,
            &observer,
            "prj",
            9,
            1,
            "coordinator",
            "scout",
        )
        .await
        .unwrap()
    };
    read().await;

    env.db
        .execute_script(
            "UPDATE turns SET state = 'running', end_reason = NULL, ended_at = NULL
                  WHERE id = 'scout-turn';
                 UPDATE runs SET status = 'live', updated_at = 5 WHERE id = 'scout-run';",
        )
        .await
        .unwrap();
    read().await;

    env.orch.process_state.processes.lock().unwrap().register(
        "scout-run".into(),
        cairn_core::internal::agent_process::process::RunHandle::test_handle(
            Some("scout-sess"),
            Some("scout"),
        ),
    );
    read().await;
    let status = env
        .db
        .query_opt_text("SELECT status FROM jobs WHERE id = 'scout'", ())
        .await
        .unwrap();
    assert_eq!(
        status.as_deref(),
        Some("running"),
        "no read relabelled the task"
    );
}
