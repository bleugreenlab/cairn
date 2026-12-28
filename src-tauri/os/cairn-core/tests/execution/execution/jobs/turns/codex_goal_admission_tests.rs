use cairn_core::execution::jobs::turns::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_core_base::storage::{migrated_test_db, SearchIndex};
use cairn_session::backends::codex::runtime::GoalTurnFence;
use std::sync::Arc;

fn test_orchestrator(db: Arc<LocalDb>) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(DbState::new(
        db,
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    Orchestrator::builder(
        state,
        Arc::new(TestServicesBuilder::new().build()),
        root,
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .build()
}

async fn seeded_db() -> Arc<LocalDb> {
    let db = Arc::new(migrated_test_db("codex-goal-admission").await);
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,current_session_id,created_at,updated_at) VALUES('j','p','running','s',1,1);
             INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at) VALUES('s','j','codex','open',1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t0','s','r','j',1,'running','initial',1,1);",
        ).await.unwrap();
    db
}

async fn event_count(db: &LocalDb, event_type: &str) -> i64 {
    let event_type = event_type.to_string();
    db.read(|conn| {
        let event_type = event_type.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM events WHERE event_type=?1",
                    (event_type.as_str(),),
                )
                .await?;
            rows.next().await?.unwrap().i64(0)
        })
    })
    .await
    .unwrap()
}

async fn watermark_and_stored(db: &LocalDb) -> ((i64, i64), i64) {
    let watermark = db
            .query_opt(
                "SELECT event_count, event_revision FROM session_skyline_watermarks WHERE session_id='s'",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?)),
            )
            .await
            .unwrap()
            .unwrap_or((0, 0));
    let stored = db
        .query_opt(
            "SELECT COUNT(*) FROM events WHERE session_id='s'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap();
    (watermark, stored)
}

#[tokio::test(flavor = "current_thread")]
async fn a_turn_never_starts_on_a_settled_run() {
    let db = seeded_db().await;
    db.execute_script(
            "UPDATE runs SET status='exited' WHERE id='r';
             UPDATE turns SET state='complete' WHERE id='t0';
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('late','s','j',2,'pending','initial',2,2);",
        )
        .await
        .unwrap();
    let orch = test_orchestrator(db.clone());
    let refusal = start_turn(&orch, "late", "r").unwrap_err();
    assert!(
        refusal.contains(cairn_workflow_core::turn::RUN_SETTLED),
        "{refusal}"
    );
    assert_eq!(
        db.query_opt_text("SELECT state FROM turns WHERE id='late'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("pending")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn replaying_a_provider_turn_against_another_run_names_the_marker_field() {
    let db = seeded_db().await;
    let orch = test_orchestrator(db.clone());
    admit_codex_goal_turn(&orch, db.clone(), "r", "s", "j", "provider", Some("t0")).unwrap();

    admit_codex_goal_turn(
        &orch,
        db.clone(),
        "another-run",
        "s",
        "j",
        "provider",
        Some("t0"),
    )
    .unwrap_err();
}

#[tokio::test(flavor = "current_thread")]
async fn a_provider_turn_on_a_closed_run_is_refused_and_binds_nothing() {
    let db = seeded_db().await;
    let orch = test_orchestrator(db.clone());
    db.execute("UPDATE turns SET state='complete' WHERE id='t0'", ())
        .await
        .unwrap();
    db.execute("UPDATE runs SET status='exited' WHERE id='r'", ())
        .await
        .unwrap();

    admit_codex_goal_turn(
        &orch,
        db.clone(),
        "r",
        "s",
        "j",
        "provider-late",
        Some("t0"),
    )
    .unwrap_err();

    assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 0);
    let turns = db
        .query_opt("SELECT COUNT(*) FROM turns", (), |row| row.i64(0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(turns, 1, "no successor turn is minted on the closed run");
}

#[tokio::test(flavor = "current_thread")]
async fn provider_turn_started_admits_the_active_launch_turn() {
    let db = seeded_db().await;
    let orch = test_orchestrator(db.clone());

    assert_eq!(
        admit_codex_goal_turn(
            &orch,
            db.clone(),
            "r",
            "s",
            "j",
            "provider-launch-turn",
            Some("t0"),
        )
        .unwrap(),
        CodexGoalTurnAdmission::Admitted("t0".to_string())
    );
    assert_eq!(
            event_count(&db, "system:codex_goal_turn_started").await,
            1,
            "the provider notification binds to the launch turn instead of entering continuation admission"
        );
    for (run, session, job) in [
        ("r", "wrong-session", "j"),
        ("r", "s", "wrong-job"),
        ("wrong-run", "s", "j"),
    ] {
        assert!(admit_codex_goal_turn(
            &orch,
            db.clone(),
            run,
            session,
            job,
            "provider-mismatch",
            Some("t0"),
        )
        .is_err());
    }
    assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 1);
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM turns", ())
            .await
            .unwrap(),
        Some(1),
        "identity rejection must neither bind a marker nor mint a turn"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn provider_goal_turn_racing_stop_is_deferred_not_crashed() {
    let db = seeded_db().await;
    db.execute(
        "UPDATE turns SET state='interrupted', end_reason='user_stop' WHERE id='t0'",
        (),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db.clone());

    assert_eq!(
        admit_codex_goal_turn(
            &orch,
            db.clone(),
            "r",
            "s",
            "j",
            "provider-raced-stop",
            Some("t0"),
        )
        .unwrap(),
        CodexGoalTurnAdmission::Deferred {
            predecessor_turn_id: "t0".to_string(),
            fence: GoalTurnFence::UserStop,
        }
    );
    assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 0);
}

async fn turn_count(db: &LocalDb) -> Option<i64> {
    db.query_opt_i64("SELECT COUNT(*) FROM turns", ())
        .await
        .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn a_goal_turn_after_a_handoff_or_stop_head_is_fenced_without_a_turn() {
    for (state, end_reason, fence) in [
        (
            "complete",
            "artifact_handoff",
            GoalTurnFence::ArtifactHandoff,
        ),
        ("interrupted", "user_stop", GoalTurnFence::UserStop),
    ] {
        let db = seeded_db().await;
        db.execute(
            "UPDATE turns SET state=?1, end_reason=?2 WHERE id='t0'",
            (state, end_reason),
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db.clone());
        for current in [None, Some("t0")] {
            assert_eq!(
                admit_codex_goal_turn(&orch, db.clone(), "r", "s", "j", "provider-late", current)
                    .unwrap(),
                CodexGoalTurnAdmission::Deferred {
                    predecessor_turn_id: "t0".to_string(),
                    fence,
                },
                "{end_reason} with current turn {current:?}"
            );
        }
        assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 0);
        assert_eq!(turn_count(&db).await, Some(1), "{end_reason} mints no turn");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_goal_turn_on_an_ended_job_is_fenced_and_on_an_idle_one_admitted() {
    for status in ["complete", "failed", "cancelled"] {
        let db = seeded_db().await;
        db.execute("UPDATE turns SET state='complete' WHERE id='t0'", ())
            .await
            .unwrap();
        db.execute("UPDATE jobs SET status=?1 WHERE id='j'", (status,))
            .await
            .unwrap();
        let orch = test_orchestrator(db.clone());
        for current in [None, Some("t0")] {
            assert_eq!(
                admit_codex_goal_turn(&orch, db.clone(), "r", "s", "j", "provider-late", current)
                    .unwrap(),
                CodexGoalTurnAdmission::Deferred {
                    predecessor_turn_id: "t0".to_string(),
                    fence: GoalTurnFence::JobEnded,
                },
                "job {status} with current turn {current:?}"
            );
        }
        assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 0);
        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id='j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some(status),
            "a fenced turn leaves the job as it was"
        );
        assert_eq!(turn_count(&db).await, Some(1));
    }
    for status in ["idle", "blocked"] {
        let db = seeded_db().await;
        db.execute("UPDATE turns SET state='complete' WHERE id='t0'", ())
            .await
            .unwrap();
        db.execute("UPDATE jobs SET status=?1 WHERE id='j'", (status,))
            .await
            .unwrap();
        let orch = test_orchestrator(db.clone());
        let admission =
            admit_codex_goal_turn(&orch, db.clone(), "r", "s", "j", "provider-next", None).unwrap();
        assert!(
            matches!(admission, CodexGoalTurnAdmission::Admitted(ref turn) if turn != "t0"),
            "job {status}: {admission:?}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_ending_run_mints_no_goal_turn() {
    for (exit_reason, end_reason) in [
        ("runner_shutdown", "host_restart"),
        ("issue_merged", "issue_merged"),
    ] {
        let db = seeded_db().await;
        db.execute(
            "UPDATE runs SET exit_reason=?1 WHERE id='r'",
            (exit_reason,),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE turns SET state='interrupted', end_reason=?1 WHERE id='t0'",
            (end_reason,),
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db.clone());
        for current in [None, Some("t0")] {
            assert_eq!(
                admit_codex_goal_turn(&orch, db.clone(), "r", "s", "j", "provider-late", current)
                    .unwrap(),
                CodexGoalTurnAdmission::RunEnding,
                "{exit_reason} with current turn {current:?}"
            );
        }
        assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 0);
        assert_eq!(turn_count(&db).await, Some(1), "{exit_reason}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_ending_run_still_attaches_its_running_turn() {
    let db = seeded_db().await;
    db.execute(
        "UPDATE runs SET exit_reason='issue_merged' WHERE id='r'",
        (),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db.clone());
    assert_eq!(
        admit_codex_goal_turn(&orch, db.clone(), "r", "s", "j", "provider", Some("t0")).unwrap(),
        CodexGoalTurnAdmission::Admitted("t0".to_string())
    );
    assert_eq!(turn_count(&db).await, Some(1));
}

#[tokio::test(flavor = "current_thread")]
async fn an_ending_run_still_fences_a_goal_turn_after_a_stop() {
    let db = seeded_db().await;
    db.execute_script(
        "UPDATE runs SET exit_reason='user_stop' WHERE id='r';
         UPDATE turns SET state='interrupted', end_reason='user_stop' WHERE id='t0';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db.clone());
    for current in [None, Some("t0")] {
        assert_eq!(
            admit_codex_goal_turn(&orch, db.clone(), "r", "s", "j", "provider", current).unwrap(),
            CodexGoalTurnAdmission::Deferred {
                predecessor_turn_id: "t0".to_string(),
                fence: GoalTurnFence::UserStop,
            }
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_goal_turn_after_a_watchdog_cut_turn_is_admitted() {
    let db = seeded_db().await;
    db.execute(
        "UPDATE turns SET state='interrupted', end_reason='watchdog_recovery' WHERE id='t0'",
        (),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db.clone());

    let admitted = admit_codex_goal_turn(
        &orch,
        db.clone(),
        "r",
        "s",
        "j",
        "provider-goal-after-watchdog",
        Some("t0"),
    )
    .unwrap();
    let CodexGoalTurnAdmission::Admitted(successor) = admitted else {
        panic!("a watchdog interrupt must not fence the goal's continuation: {admitted:?}");
    };
    assert_ne!(successor, "t0");
    assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 1);
    let (admitted_watermark, stored) = watermark_and_stored(&db).await;
    assert_eq!(
        admitted_watermark.0, stored,
        "the marker is counted once, by the insert that stored it"
    );
    assert_eq!(
        admit_codex_goal_turn(
            &orch,
            db.clone(),
            "r",
            "s",
            "j",
            "provider-goal-after-watchdog",
            Some(&successor),
        )
        .unwrap(),
        CodexGoalTurnAdmission::Admitted(successor),
        "a repeated notification for the same provider turn mints no second successor"
    );
    assert_eq!(
        watermark_and_stored(&db).await,
        (admitted_watermark, stored),
        "a repeated notification stores and counts nothing"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn provider_goal_turn_after_normal_completion_mints_successor() {
    let db = seeded_db().await;
    db.execute("UPDATE turns SET state='complete' WHERE id='t0'", ())
        .await
        .unwrap();
    let orch = test_orchestrator(db.clone());

    let admission = admit_codex_goal_turn(
        &orch,
        db.clone(),
        "r",
        "s",
        "j",
        "provider-after-complete",
        Some("t0"),
    )
    .unwrap();
    let CodexGoalTurnAdmission::Admitted(successor_id) = admission else {
        panic!("ordinary completion must admit the provider successor");
    };
    assert_ne!(successor_id, "t0");
    assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 1);
    assert_eq!(
        db.query_opt_text(
            "SELECT predecessor_id FROM turns WHERE id=?1",
            (successor_id.clone(),),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("t0")
    );
    for current in [None, Some(successor_id.as_str())] {
        assert_eq!(
            admit_codex_goal_turn(
                &orch,
                db.clone(),
                "r",
                "s",
                "j",
                "provider-after-complete",
                current,
            )
            .unwrap(),
            CodexGoalTurnAdmission::Admitted(successor_id.clone())
        );
    }
    assert_eq!(event_count(&db, "system:codex_goal_turn_started").await, 1);
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE predecessor_id='t0'", ())
            .await
            .unwrap(),
        Some(1)
    );
}
