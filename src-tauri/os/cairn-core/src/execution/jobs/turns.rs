use super::*;

#[derive(Clone)]
pub(super) struct TurnHead {
    id: String,
    state: TurnState,
}

#[cfg(test)]
mod codex_goal_admission_tests {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};
    use cairn_session::backends::codex::runtime::GoalTurnFence;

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
            crate::surface_testing::surface_ports(),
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

    /// Session `s`'s maintained (event_count, event_revision) beside the count
    /// of its stored events.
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

    /// A warm process whose turn Cairn settled points at no turn, so these
    /// successors reach admission through the job's head.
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
                    admit_codex_goal_turn(
                        &orch,
                        db.clone(),
                        "r",
                        "s",
                        "j",
                        "provider-late",
                        current
                    )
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
                    admit_codex_goal_turn(
                        &orch,
                        db.clone(),
                        "r",
                        "s",
                        "j",
                        "provider-late",
                        current
                    )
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
        // A delegated task waiting on its own child goes idle between turns;
        // its goal continuation is the task's next turn.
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
                admit_codex_goal_turn(&orch, db.clone(), "r", "s", "j", "provider-next", None)
                    .unwrap();
            assert!(
                matches!(admission, CodexGoalTurnAdmission::Admitted(ref turn) if turn != "t0"),
                "job {status}: {admission:?}"
            );
        }
    }

    /// A watchdog-cut turn (`interrupted/watchdog_recovery`) does not fence a
    /// provider goal turn. Recovery continues the job itself, but should Codex
    /// start a goal turn after the cut one (once Cairn's successor goes idle,
    /// say), it is admitted as a successor exactly as after `complete`; only a
    /// `user_stop` or `artifact_handoff` predecessor, or an ended job, fences it.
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
}

async fn claim_retry_turn_start_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
    run_id: &str,
) -> DbResult<bool> {
    let now = chrono::Utc::now().timestamp() as i32;
    let changed = conn
        .execute(
            "UPDATE turns
                SET state = 'running', run_id = ?1,
                    started_at = ?2, updated_at = ?2
              WHERE id = ?3
                AND state = 'pending'
                AND start_reason = 'retry'
                AND job_id IS NOT NULL
                AND id = (SELECT current_turn_id FROM jobs WHERE id = turns.job_id)",
            params![run_id, now, turn_id],
        )
        .await?;
    if changed > 0 {
        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
            conn,
            turn_id,
            cairn_db::stored_status::jobs::HeadTurn::Running,
            i64::from(now),
        )
        .await?;
    }
    Ok(changed > 0)
}

/// Atomically reserve an automatic retry turn for this run.
///
/// Manual continuation can only reclassify a pending retry. Once this conditional
/// transition wins, the turn is running and the user-facing path queues steering
/// rather than launching the same turn concurrently.
pub(crate) fn claim_retry_turn_start(
    orch: &Orchestrator,
    turn_id: &str,
    run_id: &str,
) -> Result<bool, String> {
    let (db, claimed) = run_db({
        let dbs = orch.db.clone();
        let turn_id = turn_id.to_string();
        let run_id = run_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            let claimed = db
                .write(|conn| {
                    let turn_id = turn_id.clone();
                    let run_id = run_id.clone();
                    Box::pin(
                        async move { claim_retry_turn_start_conn(conn, &turn_id, &run_id).await },
                    )
                })
                .await
                .map_err(|error| error.to_string())?;
            Ok((db, claimed))
        }
    })?;
    if claimed {
        let change = run_db({
            let db = db.clone();
            let turn_id = turn_id.to_string();
            async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
        })?;
        let _ = orch.services.emitter.emit("db-change", change);
    }

    Ok(claimed)
}

/// Whether a prepared launch's turn `t` still waits for the launch run `r` to
/// start it: `pending`, or an automatic retry already reserved `running` on that
/// run (see [`start_prepared_turn`]).
pub(crate) const TURN_AWAITS_LAUNCH_SQL: &str =
    "(t.state = 'pending' OR (t.state = 'running' AND t.start_reason = 'retry' AND t.run_id = r.id))";

/// Start a prepared launch's turn on `run_id`, the run whose process now holds
/// its prompt. `launch_run_id` is the run the launch was prepared for, which
/// differs from `run_id` when a warm process for the session overtook it.
///
/// A prepared turn waits `pending`, except an automatic retry's. That one was
/// reserved `running` on its launch run before the launch was prepared
/// ([`claim_retry_turn_start`]), so a continuation arriving while the launch
/// waits in admission queues as steering instead of launching the same turn
/// again. The reservation already is the start, so a reserved turn only
/// follows its prompt to `run_id`.
fn start_prepared_turn(
    orch: &Orchestrator,
    turn_id: &str,
    launch_run_id: &str,
    run_id: &str,
) -> Result<(), String> {
    let (db, reserved) = run_db({
        let dbs = orch.db.clone();
        let turn_id = turn_id.to_string();
        let launch_run_id = launch_run_id.to_string();
        let run_id = run_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            let reserved = db
                .write(|conn| {
                    let turn_id = turn_id.clone();
                    let launch_run_id = launch_run_id.clone();
                    let run_id = run_id.clone();
                    Box::pin(async move {
                        let now = chrono::Utc::now().timestamp() as i32;
                        let changed = conn
                            .execute(
                                "UPDATE turns SET run_id = ?1, updated_at = ?2
                                  WHERE id = ?3 AND run_id = ?4
                                    AND state = 'running' AND start_reason = 'retry'",
                                params![
                                    run_id.as_str(),
                                    now,
                                    turn_id.as_str(),
                                    launch_run_id.as_str()
                                ],
                            )
                            .await?;
                        Ok(changed > 0)
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            Ok((db, reserved))
        }
    })?;
    if !reserved {
        return start_turn(orch, turn_id, run_id);
    }
    anchor_review_turn(orch, &db, turn_id)?;
    let change = run_db({
        let turn_id = turn_id.to_string();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

async fn supersede_pending_retry_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
) -> DbResult<bool> {
    let now = chrono::Utc::now().timestamp() as i32;
    let changed = conn
        .execute(
            "UPDATE turns
                SET start_reason = 'follow_up', updated_at = ?1
              WHERE id = ?2 AND state = 'pending' AND start_reason = 'retry'",
            params![now, turn_id],
        )
        .await?;
    Ok(changed > 0)
}

#[cfg(test)]
mod capacity_retry_tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    async fn seed_job(db: &LocalDb) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at) VALUES ('j','p','running','s',1,1)",
            "INSERT INTO sessions (id, job_id, backend, status, created_at, updated_at) VALUES ('s','j','codex','open',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    async fn insert_turn(
        db: &LocalDb,
        id: &str,
        predecessor: Option<&str>,
        reason: TurnStartReason,
        state: TurnState,
    ) {
        let id = id.to_string();
        let predecessor = predecessor.map(str::to_string);
        db.write(|conn| {
            let id = id.clone();
            let predecessor = predecessor.clone();
            let reason = reason.clone();
            let state = state.clone();
            Box::pin(async move {
                create_turn_conn(conn, &id, "s", "j", predecessor.as_deref(), reason).await?;
                conn.execute(
                    "UPDATE turns SET state = ?1, ended_at = 2, updated_at = 2 WHERE id = ?2",
                    params![state.to_string(), id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn consecutive_retries_count_and_manual_turn_resets_budget() {
        let db = migrated_test_db("capacity-retry-count").await;
        seed_job(&db).await;
        insert_turn(
            &db,
            "t0",
            None,
            TurnStartReason::Initial,
            TurnState::Interrupted,
        )
        .await;
        insert_turn(
            &db,
            "t1",
            Some("t0"),
            TurnStartReason::Retry,
            TurnState::Interrupted,
        )
        .await;
        insert_turn(
            &db,
            "t2",
            Some("t1"),
            TurnStartReason::Retry,
            TurnState::Interrupted,
        )
        .await;
        insert_turn(
            &db,
            "t3",
            Some("t2"),
            TurnStartReason::Retry,
            TurnState::Interrupted,
        )
        .await;

        let count = db
            .read(|conn| {
                Box::pin(async move { consecutive_retry_turn_count_conn(conn, "t3").await })
            })
            .await
            .unwrap();
        assert_eq!(count, 3);

        insert_turn(
            &db,
            "t4",
            Some("t3"),
            TurnStartReason::FollowUp,
            TurnState::Interrupted,
        )
        .await;
        let reset = db
            .read(|conn| {
                Box::pin(async move { consecutive_retry_turn_count_conn(conn, "t4").await })
            })
            .await
            .unwrap();
        assert_eq!(reset, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retry_claim_is_single_and_fails_closed_when_head_changes() {
        let db = migrated_test_db("capacity-retry-claim").await;
        seed_job(&db).await;
        insert_turn(
            &db,
            "t0",
            None,
            TurnStartReason::Initial,
            TurnState::Interrupted,
        )
        .await;

        let first = db
            .write(|conn| {
                Box::pin(async move {
                    claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
                })
            })
            .await
            .unwrap();
        assert!(first.is_some());
        let second = db
            .write(|conn| {
                Box::pin(async move {
                    claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
                })
            })
            .await
            .unwrap();
        assert_eq!(second, None);

        let retry_id = first.unwrap();
        let actual = db
            .read(|conn| {
                let retry_id = retry_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT predecessor_id, state, start_reason FROM turns WHERE id = ?1",
                            (retry_id.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.expect("retry row");
                    Ok((row.text(0)?, row.text(1)?, row.text(2)?))
                })
            })
            .await
            .unwrap();
        assert_eq!(
            actual,
            ("t0".to_string(), "pending".to_string(), "retry".to_string())
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn manual_continue_reclassifies_pending_retry_and_resets_budget() {
        let db = migrated_test_db("capacity-retry-manual-reset").await;
        seed_job(&db).await;
        insert_turn(
            &db,
            "t0",
            None,
            TurnStartReason::Initial,
            TurnState::Interrupted,
        )
        .await;
        let retry_id = db
            .write(|conn| {
                Box::pin(async move {
                    claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
                })
            })
            .await
            .unwrap()
            .unwrap();
        let retry_for_update = retry_id.clone();
        assert!(db
            .write(|conn| {
                let retry_id = retry_for_update.clone();
                Box::pin(async move { supersede_pending_retry_conn(conn, &retry_id).await })
            })
            .await
            .unwrap());

        let (reason, count) = db
            .read(|conn| {
                let retry_id = retry_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT start_reason FROM turns WHERE id = ?1",
                            (retry_id.as_str(),),
                        )
                        .await?;
                    let reason = rows.next().await?.expect("retry row").text(0)?;
                    let count = consecutive_retry_turn_count_conn(conn, &retry_id).await?;
                    Ok((reason, count))
                })
            })
            .await
            .unwrap();
        assert_eq!(reason, "follow_up");
        assert_eq!(count, 0);
        assert!(!pending_retry_head_matches(Arc::new(db), "j", &retry_id).unwrap());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn manual_supersession_after_retry_read_prevents_automatic_start() {
        let db = migrated_test_db("capacity-retry-reservation-race").await;
        seed_job(&db).await;
        db.execute(
            "INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
             VALUES ('r-auto', 'j', 'p', 'starting', 1, 1)",
            (),
        )
        .await
        .unwrap();
        insert_turn(
            &db,
            "t0",
            None,
            TurnStartReason::Initial,
            TurnState::Interrupted,
        )
        .await;
        let retry_id = db
            .write(|conn| {
                Box::pin(async move {
                    claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
                })
            })
            .await
            .unwrap()
            .unwrap();

        let retry_was_pending = db
            .read(|conn| {
                let retry_id = retry_id.clone();
                Box::pin(async move {
                    let Some(head) = get_head_turn_conn(conn, "j").await? else {
                        return Ok(false);
                    };
                    Ok(head.id == retry_id && head.state == TurnState::Pending)
                })
            })
            .await
            .unwrap();
        assert!(retry_was_pending);
        let manual_id = retry_id.clone();
        assert!(db
            .write(|conn| {
                let retry_id = manual_id.clone();
                Box::pin(async move { supersede_pending_retry_conn(conn, &retry_id).await })
            })
            .await
            .unwrap());
        let automatic_id = retry_id.clone();
        assert!(!db
            .write(|conn| {
                let retry_id = automatic_id.clone();
                Box::pin(
                    async move { claim_retry_turn_start_conn(conn, &retry_id, "r-auto").await },
                )
            })
            .await
            .unwrap());

        db.execute(
            "UPDATE turns SET state = 'pending', start_reason = 'retry', run_id = NULL WHERE id = ?1",
            (retry_id.as_str(),),
        )
        .await
        .unwrap();
        let automatic_id = retry_id.clone();
        assert!(db
            .write(|conn| {
                let retry_id = automatic_id.clone();
                Box::pin(
                    async move { claim_retry_turn_start_conn(conn, &retry_id, "r-auto").await },
                )
            })
            .await
            .unwrap());
        let manual_id = retry_id.clone();
        assert!(!db
            .write(|conn| {
                let retry_id = manual_id.clone();
                Box::pin(async move { supersede_pending_retry_conn(conn, &retry_id).await })
            })
            .await
            .unwrap());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reserved_retry_can_be_abandoned_to_interrupted() {
        let db = migrated_test_db("capacity-retry-abandon-running").await;
        seed_job(&db).await;
        db.execute(
            "INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
             VALUES ('r-auto', 'j', 'p', 'starting', 1, 1)",
            (),
        )
        .await
        .unwrap();
        insert_turn(
            &db,
            "t0",
            None,
            TurnStartReason::Initial,
            TurnState::Interrupted,
        )
        .await;
        let retry_id = db
            .write(|conn| {
                Box::pin(async move {
                    claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
                })
            })
            .await
            .unwrap()
            .unwrap();
        let reserved_id = retry_id.clone();
        assert!(db
            .write(|conn| {
                let retry_id = reserved_id.clone();
                Box::pin(
                    async move { claim_retry_turn_start_conn(conn, &retry_id, "r-auto").await },
                )
            })
            .await
            .unwrap());
        let retry_arc = Arc::new(db);
        assert!(abandon_pending_retry_if_head_matches(retry_arc.clone(), "j", &retry_id,).unwrap());
        let state = retry_arc
            .read(|conn| {
                let retry_id = retry_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT state FROM turns WHERE id = ?1",
                            (retry_id.as_str(),),
                        )
                        .await?;
                    rows.next().await?.expect("retry row").text(0)
                })
            })
            .await
            .unwrap();
        assert_eq!(state, "interrupted");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn non_terminal_head_cannot_be_claimed() {
        let db = migrated_test_db("capacity-retry-nonterminal").await;
        seed_job(&db).await;
        insert_turn(
            &db,
            "t0",
            None,
            TurnStartReason::Initial,
            TurnState::Running,
        )
        .await;
        let claimed = db
            .write(|conn| {
                Box::pin(async move {
                    claim_retry_successor_if_head_matches_conn(conn, "j", "s", "t0").await
                })
            })
            .await
            .unwrap();
        assert_eq!(claimed, None);
    }
}

async fn claim_retry_successor_if_head_matches_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    session_id: &str,
    expected_head_turn_id: &str,
) -> DbResult<Option<String>> {
    let Some(head) = get_head_turn_conn(conn, job_id).await? else {
        return Ok(None);
    };
    if head.id != expected_head_turn_id || !head.state.is_terminal() {
        return Ok(None);
    }
    let mut active_rows = conn
        .query(
            "SELECT 1 FROM turns WHERE job_id = ?1 AND state IN ('pending', 'running') LIMIT 1",
            (job_id,),
        )
        .await?;
    if active_rows.next().await?.is_some() {
        return Ok(None);
    }
    let mut successor_rows = conn
        .query(
            "SELECT 1 FROM turns WHERE predecessor_id = ?1 LIMIT 1",
            (expected_head_turn_id,),
        )
        .await?;
    if successor_rows.next().await?.is_some() {
        return Ok(None);
    }
    let retry_turn_id = ids::mint_child(job_id);
    create_successor_turn_conn(
        conn,
        &retry_turn_id,
        session_id,
        job_id,
        expected_head_turn_id,
        TurnStartReason::Retry,
    )
    .await?;
    Ok(Some(retry_turn_id))
}

pub(crate) async fn consecutive_retry_turn_count_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    head_turn_id: &str,
) -> DbResult<u32> {
    let mut count = 0;
    let mut turn_id = Some(head_turn_id.to_string());
    while let Some(id) = turn_id {
        let mut rows = conn
            .query(
                "SELECT start_reason, predecessor_id FROM turns WHERE id = ?1",
                (id.as_str(),),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            break;
        };
        if row.text(0)? != TurnStartReason::Retry.to_string() {
            break;
        }
        count += 1;
        turn_id = row.opt_text(1)?;
    }
    Ok(count)
}

pub(crate) fn consecutive_retry_turn_count(
    db: Arc<LocalDb>,
    head_turn_id: &str,
) -> Result<u32, String> {
    run_db({
        let head_turn_id = head_turn_id.to_string();
        async move {
            db.read(|conn| {
                let head_turn_id = head_turn_id.clone();
                Box::pin(
                    async move { consecutive_retry_turn_count_conn(conn, &head_turn_id).await },
                )
            })
            .await
            .map_err(|error| error.to_string())
        }
    })
}

/// Atomically claims one retry successor for the expected terminal job head.
///
/// The predecessor identity is the idempotency boundary: if a user continuation
/// or another retry claimant has already changed the head, this returns no work.
pub(crate) fn claim_retry_successor_if_head_matches(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    job_id: &str,
    session_id: &str,
    expected_head_turn_id: &str,
) -> Result<Option<String>, String> {
    let claimed = run_db({
        let job_id = job_id.to_string();
        let session_id = session_id.to_string();
        let expected_head_turn_id = expected_head_turn_id.to_string();
        let db = db.clone();
        async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                let session_id = session_id.clone();
                let expected_head_turn_id = expected_head_turn_id.clone();
                Box::pin(async move {
                    claim_retry_successor_if_head_matches_conn(
                        conn,
                        &job_id,
                        &session_id,
                        &expected_head_turn_id,
                    )
                    .await
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    if let Some(turn_id) = claimed.as_deref() {
        let change = run_db({
            let db = db.clone();
            let turn_id = turn_id.to_string();
            async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "insert").await) }
        })?;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(claimed)
}

pub(crate) fn pending_retry_head_matches(
    db: Arc<LocalDb>,
    job_id: &str,
    retry_turn_id: &str,
) -> Result<bool, String> {
    run_db({
        let job_id = job_id.to_string();
        let retry_turn_id = retry_turn_id.to_string();
        async move {
            db.read(|conn| {
                let job_id = job_id.clone();
                let retry_turn_id = retry_turn_id.clone();
                Box::pin(async move {
                    let Some(head) = get_head_turn_conn(conn, &job_id).await? else {
                        return Ok(false);
                    };
                    if head.id != retry_turn_id
                        || !matches!(head.state, TurnState::Pending | TurnState::Running)
                    {
                        return Ok(false);
                    }
                    let mut rows = conn
                        .query(
                            "SELECT start_reason FROM turns WHERE id = ?1",
                            (retry_turn_id.as_str(),),
                        )
                        .await?;
                    Ok(rows
                        .next()
                        .await?
                        .map(|row| row.text(0))
                        .transpose()?
                        .as_deref()
                        == Some("retry"))
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })
}

pub(crate) fn abandon_pending_retry_if_head_matches(
    db: Arc<LocalDb>,
    job_id: &str,
    retry_turn_id: &str,
) -> Result<bool, String> {
    run_db({
        let job_id = job_id.to_string();
        let retry_turn_id = retry_turn_id.to_string();
        async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                let retry_turn_id = retry_turn_id.clone();
                Box::pin(async move {
                    let Some(head) = get_head_turn_conn(conn, &job_id).await? else {
                        return Ok(false);
                    };
                    if head.id != retry_turn_id
                        || !matches!(head.state, TurnState::Pending | TurnState::Running)
                    {
                        return Ok(false);
                    }
                    let now = chrono::Utc::now().timestamp() as i32;
                    let changed = conn
                        .execute(
                            "UPDATE turns
                                SET state = 'interrupted', ended_at = ?1, updated_at = ?1
                              WHERE id = ?2
                                AND state IN ('pending', 'running')
                                AND start_reason = 'retry'",
                            params![now, retry_turn_id.as_str()],
                        )
                        .await?;
                    if changed > 0 {
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &retry_turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Idle,
                            i64::from(now),
                        )
                        .await?;
                        // The retry never started: the failure it was owed to
                        // answer is the operator's again.
                        let mut rows = conn
                            .query(
                                "SELECT predecessor_id FROM turns WHERE id = ?1",
                                params![retry_turn_id.as_str()],
                            )
                            .await?;
                        let predecessor = match rows.next().await? {
                            Some(row) => row.opt_text(0)?,
                            None => None,
                        };
                        drop(rows);
                        if let Some(predecessor) = predecessor {
                            let _ = cairn_db::stored_status::notifications::failure_given_up(
                                conn,
                                &predecessor,
                            )
                            .await?;
                        }
                    }
                    conn.on_commit(cairn_db::admission_hint::evidence_changed);
                    Ok(changed > 0)
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })
}

async fn next_turn_sequence_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    session_id: &str,
) -> DbResult<i32> {
    let mut rows = conn
        .query(
            "SELECT MAX(sequence) FROM turns WHERE session_id = ?1",
            (session_id,),
        )
        .await?;
    let max_seq = rows
        .next()
        .await?
        .map(|row| row.opt_i64(0))
        .transpose()?
        .flatten();
    Ok(max_seq.map(|seq| seq as i32).unwrap_or(0) + 1)
}

async fn get_head_turn_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<TurnHead>> {
    let mut rows = conn
        .query(
            "SELECT t.id, t.state
             FROM jobs j
             LEFT JOIN turns current ON current.id = j.current_turn_id
             JOIN turns t ON t.id = COALESCE(
                 current.id,
                 (SELECT fallback.id
                    FROM turns fallback
                   WHERE fallback.job_id = j.id
                   ORDER BY fallback.created_at DESC, fallback.sequence DESC
                   LIMIT 1)
             )
             WHERE j.id = ?1
             LIMIT 1",
            (job_id,),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            let state = row.text(1)?.parse().map_err(DbError::Row)?;
            Ok(TurnHead {
                id: row.text(0)?,
                state,
            })
        })
        .transpose()
}

/// Whether a live durable suspension owns `turn_id` on this job: a `pending` or
/// `resolving` `agent_waits` row that either parked this turn
/// (`predecessor_turn_id`) or has already claimed its continuation
/// (`successor_turn_id`).
///
/// Ownership is a fact about the wait, not about the turn's state. Parking a
/// turn YIELDS it and `yielded` is terminal, so a wait's window is exactly the
/// span in which the head reads as finished while its successor is still the
/// wait's to create. Anything deciding whether it may mint a successor must ask
/// this first (CAIRN-4721).
async fn durable_wait_owns_turn_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    turn_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1
               FROM agent_waits
              WHERE job_id = ?1
                AND state IN ('pending', 'resolving')
                AND (
                    predecessor_turn_id = ?2
                    OR successor_turn_id = ?2
                )
              LIMIT 1",
            params![job_id, turn_id],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

async fn create_turn_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
    session_id: &str,
    job_id: &str,
    predecessor_id: Option<&str>,
    start_reason: TurnStartReason,
) -> DbResult<()> {
    let mut active_rows = conn
        .query(
            "SELECT COUNT(*) FROM turns
             WHERE job_id = ?1 AND (state = 'pending' OR state = 'running')",
            (job_id,),
        )
        .await?;
    let active_count = active_rows
        .next()
        .await?
        .map(|row| row.i64(0))
        .transpose()?
        .unwrap_or(0);
    if active_count > 0 {
        return Err(db_internal(format!(
            "Job {} already has an active turn (pending or running)",
            job_id
        )));
    }

    if let Some(pred_id) = predecessor_id {
        let mut successor_rows = conn
            .query(
                "SELECT COUNT(*) FROM turns WHERE predecessor_id = ?1",
                (pred_id,),
            )
            .await?;
        let successor_count = successor_rows
            .next()
            .await?
            .map(|row| row.i64(0))
            .transpose()?
            .unwrap_or(0);
        if successor_count > 0 {
            return Err(db_internal(format!(
                "Turn {} already has a successor",
                pred_id
            )));
        }
    }

    let now = chrono::Utc::now().timestamp() as i32;
    let sequence = next_turn_sequence_conn(conn, session_id).await?;
    let state = TurnState::Pending.to_string();
    let reason = start_reason.to_string();
    conn.execute(
        "INSERT INTO turns(
            id, session_id, run_id, job_id, sequence, predecessor_id,
            state, yield_reason, start_reason, created_at, started_at, ended_at, updated_at
        )
        VALUES (?1, ?2, NULL, ?3, ?4, ?5, ?6, NULL, ?7, ?8, NULL, NULL, ?8)",
        params![
            turn_id,
            session_id,
            Some(job_id),
            sequence,
            predecessor_id,
            state.as_str(),
            reason.as_str(),
            now,
        ],
    )
    .await?;
    conn.execute(
        "UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2",
        params![Some(turn_id), job_id],
    )
    .await?;
    let _ =
        cairn_db::stored_status::notifications::turn_started(conn, job_id, turn_id, i64::from(now))
            .await?;
    let _ = cairn_db::stored_status::jobs::set_head_turn(
        conn,
        job_id,
        cairn_db::stored_status::jobs::HeadTurn::Running,
        i64::from(now),
    )
    .await?;
    Ok(())
}

pub(super) async fn create_initial_turn_db(
    db: Arc<LocalDb>,
    turn_id: String,
    session_id: String,
    job_id: String,
) -> Result<(), String> {
    db.write(|conn| {
        let turn_id = turn_id.clone();
        let session_id = session_id.clone();
        let job_id = job_id.clone();
        Box::pin(async move {
            create_turn_conn(
                conn,
                &turn_id,
                &session_id,
                &job_id,
                None,
                TurnStartReason::Initial,
            )
            .await
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(super) fn create_initial_turn(
    orch: &Orchestrator,
    turn_id: &str,
    session_id: &str,
    job_id: &str,
) -> Result<(), String> {
    let db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    run_db(create_initial_turn_db(
        db.clone(),
        turn_id.to_string(),
        session_id.to_string(),
        job_id.to_string(),
    ))?;
    let change = run_db({
        let db = db.clone();
        let turn_id = turn_id.to_string();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "insert").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

pub(super) async fn create_successor_turn_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
    session_id: &str,
    job_id: &str,
    predecessor_id: &str,
    start_reason: TurnStartReason,
) -> DbResult<()> {
    let mut rows = conn
        .query("SELECT state FROM turns WHERE id = ?1", (predecessor_id,))
        .await?;
    let pred_state = rows
        .next()
        .await?
        .map(|row| row.text(0))
        .transpose()?
        .ok_or_else(|| db_internal("Predecessor turn not found"))?;
    let pred_state: TurnState = pred_state
        .parse()
        .map_err(|e| db_internal(format!("Invalid predecessor state: {e}")))?;
    if !pred_state.is_terminal() {
        return Err(db_internal(format!(
            "Predecessor turn {} is in non-terminal state {:?}",
            predecessor_id, pred_state
        )));
    }

    create_turn_conn(
        conn,
        turn_id,
        session_id,
        job_id,
        Some(predecessor_id),
        start_reason,
    )
    .await
}

pub(crate) fn create_followup_turn(
    orch: &Orchestrator,
    session_id: &str,
    job_id: &str,
    supersede_pending_retry: bool,
    start_reason: TurnStartReason,
) -> Result<String, String> {
    #[cfg(any(test, feature = "test-utils"))]
    let is_correction_recovery = matches!(start_reason, TurnStartReason::CorrectionRecovery);
    let (db, turn_id, created) = run_db({
        let dbs = orch.db.clone();
        let session_id = session_id.to_string();
        let job_id = job_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())?;
            let (turn_id, created) = db
                .write(|conn| {
                    let session_id = session_id.clone();
                    let job_id = job_id.clone();
                    let start_reason = start_reason.clone();
                    Box::pin(async move {
                        let head_turn = get_head_turn_conn(conn, &job_id).await?;
                        let new_turn_id = ids::mint_child(&job_id);
                        if let Some(head) = head_turn {
                            if head.state == TurnState::Pending {
                                if supersede_pending_retry {
                                    supersede_pending_retry_conn(conn, &head.id).await?;
                                }
                                return Ok((head.id, false));
                            }
                            create_successor_turn_conn(
                                conn,
                                &new_turn_id,
                                &session_id,
                                &job_id,
                                &head.id,
                                start_reason,
                            )
                            .await?;
                            Ok((new_turn_id, true))
                        } else {
                            create_turn_conn(
                                conn,
                                &new_turn_id,
                                &session_id,
                                &job_id,
                                None,
                                start_reason,
                            )
                            .await?;
                            Ok((new_turn_id, true))
                        }
                    })
                })
                .await
                .map_err(|e| e.to_string())?;
            Ok((db, turn_id, created))
        }
    })?;
    if created {
        #[cfg(any(test, feature = "test-utils"))]
        if is_correction_recovery {
            use crate::messages::replacement_lifecycle_tests::{reach, LifecyclePoint};
            reach(orch, job_id, LifecyclePoint::RecoveryTurnCommitted);
        }
        let change = run_db({
            let db = db.clone();
            let turn_id = turn_id.clone();
            async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "insert").await) }
        })?;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(turn_id)
}

/// Start a prepared launch's turn on `run_id`, then publish it as that process's
/// current turn.
///
/// The order is the constraint: Codex's reader admits the provider's first
/// `TurnStarted` against the published turn and accepts only a turn already
/// running on its run, so a turn published first crashes a healthy launch. The
/// caller holds the job launch lock, which the reader takes before it reads the
/// published turn, so the reader sees neither half of this alone.
pub(super) fn start_prepared_turn_and_publish(
    orch: &Orchestrator,
    turn_id: &str,
    launch_run_id: &str,
    identity: &crate::agent_process::process::ProcessIdentity,
) -> Result<crate::agent_process::process::ProcessTurnOwner, String> {
    let run_id = identity.run_id();
    start_prepared_turn(orch, turn_id, launch_run_id, run_id)?;
    orch.process_state
        .begin_turn_if_identity(identity, turn_id)
        .ok_or_else(|| {
            format!("process {run_id} disappeared or was replaced during prepared turn attachment")
        })
}

/// Every identity field on which a stored `record` disagrees with the active
/// launch, as a rejection reports it, or `None` when all agree. Both sides are
/// `[session, job, run]`. A rejection outlives the process that raised it, and
/// these ids are all it has to name the field; they carry no prompt text or
/// credentials.
fn launch_identity_disagreements(
    record: &str,
    stored: [Option<&str>; 3],
    launch: [&str; 3],
) -> Option<String> {
    let disagreements: Vec<String> = ["session", "job", "run"]
        .into_iter()
        .zip(stored)
        .zip(launch)
        .filter(|((_, stored), launch)| *stored != Some(*launch))
        .map(|((field, stored), launch)| {
            format!(
                "{field} disagrees ({record}: {}, launch: {launch})",
                stored.unwrap_or("none")
            )
        })
        .collect();
    (!disagreements.is_empty()).then(|| disagreements.join("; "))
}

/// Durably bind one provider-created Codex turn to exactly one Cairn turn.
/// The event marker and successor start share a transaction, so notification
/// replay after a host restart returns the original turn instead of minting one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CodexGoalTurnAdmission {
    Admitted(String),
    Deferred {
        predecessor_turn_id: String,
        fence: cairn_session::backends::codex::runtime::GoalTurnFence,
    },
}

/// Why a provider goal turn following the terminal `predecessor_id` must be
/// fenced rather than admitted as the job's continuation, if it must.
///
/// A goal continuation belongs to a job that is still working: a predecessor
/// that ended in a Stop or a handoff of its terminal artifact, or a job that
/// has ended, leaves nothing to continue. Such a successor is the
/// provider acting on a goal it began continuing before Cairn's pause reached
/// it, or a notification replayed after the job settled. When the job runs
/// again, its own admission starts the Cairn turn and reactivates the goal.
async fn terminal_predecessor_fence_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    predecessor_id: &str,
) -> DbResult<Option<cairn_session::backends::codex::runtime::GoalTurnFence>> {
    use cairn_session::backends::codex::runtime::GoalTurnFence;
    let mut rows = conn
        .query(
            "SELECT end_reason FROM turns WHERE id = ?1",
            (predecessor_id,),
        )
        .await?;
    let end_reason = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    if let Some(fence) = predecessor_end_fence(end_reason.as_deref()) {
        return Ok(Some(fence));
    }
    let mut rows = conn
        .query("SELECT status FROM jobs WHERE id = ?1", (job_id,))
        .await?;
    let status = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    Ok(
        matches!(status.as_deref(), Some("complete" | "failed" | "cancelled"))
            .then_some(GoalTurnFence::JobEnded),
    )
}

/// The fence a terminal predecessor's own end reason sets, whatever its job's
/// status: a Stop or a handoff of the terminal artifact. The reader writes
/// both with the settle.
fn predecessor_end_fence(
    end_reason: Option<&str>,
) -> Option<cairn_session::backends::codex::runtime::GoalTurnFence> {
    use cairn_session::backends::codex::runtime::GoalTurnFence;
    match end_reason {
        Some("user_stop") => Some(GoalTurnFence::UserStop),
        Some("artifact_handoff") => Some(GoalTurnFence::ArtifactHandoff),
        _ => None,
    }
}

/// Whether admitting `provider_turn_id` would decide on its job's status, the
/// one fact a predecessor's turn-end tail writes after the reader moves on:
/// the start is not already bound, its predecessor ([`admit_codex_goal_turn`]'s
/// choice: `current_turn_id`, else the job's head) is settled, no durable wait
/// owns that predecessor, and the predecessor's own end does not fence it. Every
/// other admission reads only facts the reader has already written.
pub(crate) fn goal_admission_reads_job_status(
    db: Arc<LocalDb>,
    job_id: &str,
    current_turn_id: Option<&str>,
    provider_turn_id: &str,
) -> Result<bool, String> {
    let job_id = job_id.to_string();
    let current_turn_id = current_turn_id.map(str::to_string);
    let marker_id = format!("codex-goal-turn:{provider_turn_id}");
    run_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            let current_turn_id = current_turn_id.clone();
            let marker_id = marker_id.clone();
            Box::pin(async move {
                let mut bound = conn
                    .query("SELECT 1 FROM events WHERE id = ?1", (marker_id.as_str(),))
                    .await?;
                if bound.next().await?.is_some() {
                    return Ok(false);
                }
                drop(bound);
                let predecessor = match current_turn_id {
                    Some(turn_id) => turn_id,
                    None => match get_head_turn_conn(conn, &job_id).await? {
                        Some(head) => head.id,
                        None => return Ok(false),
                    },
                };
                let mut rows = conn
                    .query(
                        "SELECT state, end_reason FROM turns WHERE id = ?1",
                        (predecessor.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(false);
                };
                let settled = row
                    .text(0)?
                    .parse::<TurnState>()
                    .is_ok_and(|state| state.is_terminal());
                let end_reason = row.opt_text(1)?;
                drop(rows);
                if !settled || durable_wait_owns_turn_conn(conn, &job_id, &predecessor).await? {
                    return Ok(false);
                }
                Ok(predecessor_end_fence(end_reason.as_deref()).is_none())
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

/// Whether a provider start for `provider_turn_id` is a stale native start
/// queued behind Cairn's own delivery: the running Cairn turn
/// `current_turn_id` has a delivered provider turn `delivered_turn_id`, a
/// different one whose start no admission has bound yet. Codex runs one turn
/// per thread, so a start that arrives while the delivered turn's own start is
/// still queued was begun before that delivery. A replayed start that is
/// already bound is never stale: its binding answers it.
pub(crate) fn goal_start_superseded_by_delivery(
    db: Arc<LocalDb>,
    current_turn_id: &str,
    delivered_turn_id: &str,
    provider_turn_id: &str,
) -> Result<bool, String> {
    if delivered_turn_id == provider_turn_id {
        return Ok(false);
    }
    let (current, delivered, incoming) = (
        current_turn_id.to_string(),
        format!("codex-goal-turn:{delivered_turn_id}"),
        format!("codex-goal-turn:{provider_turn_id}"),
    );
    run_db(async move {
        db.query_opt_i64(
            "SELECT (SELECT state FROM turns WHERE id = ?1) = 'running'
                AND NOT EXISTS (SELECT 1 FROM events WHERE id = ?2)
                AND NOT EXISTS (SELECT 1 FROM events WHERE id = ?3)",
            (current, delivered, incoming),
        )
        .await
        .map(|stale| stale == Some(1))
        .map_err(|error| error.to_string())
    })
}

/// The refusal [`admit_codex_goal_turn`] returns for a provider turn on a run
/// whose row is already closed.
pub(crate) const CODEX_GOAL_TURN_ON_CLOSED_RUN: &str =
    "Codex provider turn arrived on a closed run";

pub(crate) fn admit_codex_goal_turn(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    run_id: &str,
    session_id: &str,
    job_id: &str,
    provider_turn_id: &str,
    current_turn_id: Option<&str>,
) -> Result<CodexGoalTurnAdmission, String> {
    let run_id = run_id.to_string();
    let session_id = session_id.to_string();
    let job_id = job_id.to_string();
    let provider_turn_id = provider_turn_id.to_string();
    let current_turn_id = current_turn_id.map(str::to_string);
    let marker_id = format!("codex-goal-turn:{provider_turn_id}");
    let turn_id = run_db({
        let db = db.clone();
        async move {
            db.write(|conn| {
                let run_id = run_id.clone();
                let session_id = session_id.clone();
                let job_id = job_id.clone();
                let provider_turn_id = provider_turn_id.clone();
                let current_turn_id = current_turn_id.clone();
                let marker_id = marker_id.clone();
                Box::pin(async move {
                    let mut existing = conn
                        .query(
                            "SELECT e.turn_id, e.run_id, e.session_id, t.job_id
                               FROM events e
                               LEFT JOIN turns t ON t.id = e.turn_id
                              WHERE e.id = ?1",
                            (marker_id.as_str(),),
                        )
                        .await?;
                    if let Some(row) = existing.next().await? {
                        let turn_id = row
                            .opt_text(0)?
                            .ok_or_else(|| db_internal("Codex goal turn marker has no Cairn turn"))?;
                        let marker_run = row.text(1)?;
                        let marker_session = row.opt_text(2)?;
                        let marker_job = row.opt_text(3)?;
                        if let Some(disagreements) = launch_identity_disagreements(
                            "marker",
                            [
                                marker_session.as_deref(),
                                marker_job.as_deref(),
                                Some(marker_run.as_str()),
                            ],
                            [session_id.as_str(), job_id.as_str(), run_id.as_str()],
                        ) {
                            return Err(db_internal(format!(
                                "Codex provider turn {provider_turn_id} is already bound to another Cairn run through turn {turn_id}: {disagreements}"
                            )));
                        }
                        return Ok(CodexGoalTurnAdmission::Admitted(turn_id));
                    }

                    // A provider turn arriving on a closed run would run where
                    // nothing can stop or settle it. Refusing it ends the
                    // reader, and with it the process the rows no longer own.
                    let mut run_rows = conn
                        .query("SELECT status FROM runs WHERE id = ?1", (run_id.as_str(),))
                        .await?;
                    if let Some(row) = run_rows.next().await? {
                        let status = row.text(0)?;
                        if matches!(status.as_str(), "exited" | "crashed") {
                            return Err(db_internal(format!(
                                "{CODEX_GOAL_TURN_ON_CLOSED_RUN}: run {run_id} is {status}"
                            )));
                        }
                    }
                    drop(run_rows);

                    let turn_id = if let Some(current_turn_id) = current_turn_id {
                        let mut rows = conn
                            .query(
                                "SELECT session_id, job_id, run_id, state FROM turns WHERE id = ?1",
                                (current_turn_id.as_str(),),
                            )
                            .await?;
                        let row = rows
                            .next()
                            .await?
                            .ok_or_else(|| {
                                db_internal(format!("active Cairn turn {current_turn_id} not found"))
                            })?;
                        let turn_session = row.text(0)?;
                        let turn_job = row.opt_text(1)?;
                        let turn_run = row.opt_text(2)?;
                        if let Some(disagreements) = launch_identity_disagreements(
                            "turn",
                            [
                                Some(turn_session.as_str()),
                                turn_job.as_deref(),
                                turn_run.as_deref(),
                            ],
                            [session_id.as_str(), job_id.as_str(), run_id.as_str()],
                        ) {
                            return Err(db_internal(format!(
                                "Codex provider turn conflicts with active Cairn turn {current_turn_id}: {disagreements}"
                            )));
                        }
                        let state = row.text(3)?;
                        if state != "running" {
                            if durable_wait_owns_turn_conn(conn, &job_id, &current_turn_id).await? {
                                return Ok(CodexGoalTurnAdmission::Deferred {
                                    predecessor_turn_id: current_turn_id,
                                    fence: cairn_session::backends::codex::runtime::GoalTurnFence::DurableWait,
                                });
                            }
                            let state: TurnState = state
                                .parse()
                                .map_err(|error: String| db_internal(error))?;
                            // Stop terminalizes the Cairn turn before pausing and
                            // interrupting the provider under its stdin lock, so a
                            // provider successor already in flight can arrive while
                            // the process still points at that terminal turn. It
                            // belongs to the stopped goal, not to a continuation.
                            if state.is_terminal() {
                                if let Some(fence) =
                                    terminal_predecessor_fence_conn(conn, &job_id, &current_turn_id)
                                        .await?
                                {
                                    return Ok(CodexGoalTurnAdmission::Deferred {
                                        predecessor_turn_id: current_turn_id,
                                        fence,
                                    });
                                }
                                let new_turn_id = ids::mint_child(&job_id);
                                create_successor_turn_conn(
                                    conn,
                                    &new_turn_id,
                                    &session_id,
                                    &job_id,
                                    &current_turn_id,
                                    TurnStartReason::FollowUp,
                                )
                                .await?;
                                let now = chrono::Utc::now().timestamp() as i32;
                                conn.execute(
                                    "UPDATE turns SET state='running', run_id=?1, started_at=?2, updated_at=?2 WHERE id=?3 AND state='pending'",
                                    params![run_id.as_str(), now, new_turn_id.as_str()],
                                )
                                .await?;
                                new_turn_id
                            } else {
                                return Err(db_internal(format!(
                                    "Codex provider turn conflicts with active Cairn turn {current_turn_id}: turn is {state}, neither running nor terminal"
                                )));
                            }
                        } else {
                            current_turn_id
                        }
                    } else {
                        let head = get_head_turn_conn(conn, &job_id)
                            .await?
                            .ok_or_else(|| db_internal("Codex goal continuation has no predecessor"))?;
                        // The wait comes before the state: a durable suspension
                        // parks its turn by yielding it, and `yielded` is terminal.
                        // Reading the state first let a provider goal notification
                        // mistake a parked head for a finished one and mint a
                        // successor competing with the `wait_resolved` turn the
                        // resolution creates, leaving the job with two.
                        if durable_wait_owns_turn_conn(conn, &job_id, &head.id).await? {
                            return Ok(CodexGoalTurnAdmission::Deferred {
                                predecessor_turn_id: head.id,
                                fence: cairn_session::backends::codex::runtime::GoalTurnFence::DurableWait,
                            });
                        }
                        if !head.state.is_terminal() {
                            return Err(db_internal(format!(
                                "Codex goal continuation conflicts with non-terminal turn {} without durable suspension ownership",
                                head.id
                            )));
                        }
                        // A warm process whose turn Cairn settled has no current
                        // turn, so a successor after a handoff or a Stop lands here.
                        if let Some(fence) =
                            terminal_predecessor_fence_conn(conn, &job_id, &head.id).await?
                        {
                            return Ok(CodexGoalTurnAdmission::Deferred {
                                predecessor_turn_id: head.id,
                                fence,
                            });
                        }
                        let new_turn_id = ids::mint_child(&job_id);
                        create_successor_turn_conn(
                            conn,
                            &new_turn_id,
                            &session_id,
                            &job_id,
                            &head.id,
                            TurnStartReason::FollowUp,
                        )
                        .await?;
                        let now = chrono::Utc::now().timestamp() as i32;
                        conn.execute(
                            "UPDATE turns SET state='running', run_id=?1, started_at=?2, updated_at=?2 WHERE id=?3 AND state='pending'",
                            params![run_id.as_str(), now, new_turn_id.as_str()],
                        )
                        .await?;
                        new_turn_id
                    };
                    let now = chrono::Utc::now().timestamp() as i32;
                    let data = {
                        use cairn_session::agent_process::stream::TranscriptJson;
                        crate::agent_process::stream::TranscriptEvent {
                            event_type: "system:codex_goal_turn_started".to_string(),
                            session_id: Some(session_id.clone()),
                            parent_tool_use_id: None,
                            content: None,
                            thinking: None,
                            tool_name: None,
                            tool_input: None,
                            tool_uses: None,
                            tool_use_id: None,
                            tool_result: None,
                            is_error: false,
                            thinking_ms: None,
                            queued_message_id: None,
                            raw: Some(serde_json::json!({"providerTurnId": provider_turn_id})),
                        }
                        .observed()
                        .to_event_json()
                    };
                    crate::transcripts::stream_store::insert_event_conn(
                        conn,
                        &crate::transcripts::stream_store::EventInsert {
                            id: marker_id.clone(),
                            run_id: run_id.clone(),
                            session_id: Some(session_id.clone()),
                            timestamp: now,
                            selected_model: None,
                            event_type: "system:codex_goal_turn_started".to_string(),
                            data,
                            parent_tool_use_id: None,
                            created_at: now,
                            input_tokens: None,
                            cache_read_tokens: None,
                            cache_create_tokens: None,
                            output_tokens: None,
                            thinking_tokens: None,
                            turn_id: Some(turn_id.clone()),
                            cost_usd: None,
                        },
                    )
                    .await?;
                    conn.execute(
                        "UPDATE jobs SET current_turn_id=?1, status='running', updated_at=?2 WHERE id=?3",
                        params![turn_id.as_str(), now, job_id.as_str()],
                    )
                    .await?;
                    {
                        use cairn_db::stored_status::notifications as stored;
                        let _ = stored::current_turn_moved(conn, &job_id, Some(&turn_id)).await?;
                        let _ = stored::job_status_written(conn, &job_id, "running").await?;
                    }
                    // The head is now the running turn this admission claimed.
                    let _ = cairn_db::stored_status::jobs::set_head_turn(
                        conn,
                        &job_id,
                        cairn_db::stored_status::jobs::HeadTurn::Running,
                        i64::from(now),
                    )
                    .await?;
                    Ok(CodexGoalTurnAdmission::Admitted(turn_id))
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    let CodexGoalTurnAdmission::Admitted(admitted_turn_id) = &turn_id else {
        return Ok(turn_id);
    };
    let change = run_db({
        let db = db.clone();
        let turn_id = admitted_turn_id.clone();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(turn_id)
}

pub(super) fn anchor_review_turn(
    orch: &Orchestrator,
    db: &LocalDb,
    turn_id: &str,
) -> Result<(), String> {
    run_db_borrowed(crate::artifacts::review_anchor::at_turn_start(
        orch, db, turn_id,
    ))
}

/// Flip a job's pending turn to `running` and wire it to `run_id`. Resolves the
/// run's owning database (fail-closed via `owning_db_for_run`) so a team job's
/// turn lands in its synced replica, then emits the scoped `turns` db-change.
///
/// This is the canonical turn-start the host job-start paths call. It replaced a
/// hand-rolled duplicate in the Tauri layer that wrote the `turns` UPDATE
/// unconditionally to the private DB, stranding a team job's turn (CAIRN-2206).
pub fn start_turn(orch: &Orchestrator, turn_id: &str, run_id: &str) -> Result<(), String> {
    let (db, _session_id, _job_id) = run_db({
        let dbs = orch.db.clone();
        let turn_id = turn_id.to_string();
        let run_id = run_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            let (session_id, job_id) = db
                .write(|conn| {
                    let turn_id = turn_id.clone();
                    let run_id = run_id.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT state, session_id, job_id FROM turns WHERE id = ?1",
                                (turn_id.as_str(),),
                            )
                            .await?;
                        let row = rows
                            .next()
                            .await?
                            .ok_or_else(|| db_internal("turn not found"))?;
                        let current = row.text(0)?;
                        let session_id = row.text(1)?;
                        let job_id = row.opt_text(2)?;
                        let from: TurnState = current.parse().map_err(|_| {
                            db_internal(format!("unparseable current state: {}", current))
                        })?;
                        if from != TurnState::Pending {
                            return Err(db_internal(format!(
                                "turn {} can only start from pending, got {}",
                                turn_id, from
                            )));
                        }
                        let now = chrono::Utc::now().timestamp() as i32;
                        conn.execute(
                            "UPDATE turns
                             SET state = 'running', run_id = ?1, started_at = ?2, updated_at = ?2
                             WHERE id = ?3",
                            params![run_id.as_str(), now, turn_id.as_str()],
                        )
                        .await?;
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Running,
                            i64::from(now),
                        )
                        .await?;
                        Ok((session_id, job_id))
                    })
                })
                .await
                .map_err(|e| e.to_string())?;
            Ok((db, session_id, job_id))
        }
    })?;
    anchor_review_turn(orch, &db, turn_id)?;
    let change = run_db({
        let db = db.clone();
        let turn_id = turn_id.to_string();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

fn valid_running_transition(from: &JobStatus) -> bool {
    matches!(
        from,
        JobStatus::Pending
            | JobStatus::Complete
            | JobStatus::Failed
            | JobStatus::Blocked
            | JobStatus::Idle
    )
}

pub(super) fn transition_job_to_running(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    let db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let (execution_id, issue_id) = run_db({
        let db = db.clone();
        let job_id = job_id.to_string();
        async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT status, execution_id, issue_id FROM jobs WHERE id = ?1",
                            (job_id.as_str(),),
                        )
                        .await?;
                    let Some(row) = rows.next().await? else {
                        return Err(db_internal(format!("job not found: {job_id}")));
                    };
                    let current_str = row.text(0)?;
                    let execution_id = row.opt_text(1)?;
                    let issue_id = row.opt_text(2)?;
                    let from: JobStatus = current_str.parse().map_err(|_| {
                        db_internal(format!("unparseable current status: {}", current_str))
                    })?;
                    if from == JobStatus::Running {
                        return Ok((execution_id, issue_id));
                    }
                    if !valid_running_transition(&from) {
                        return Err(db_internal(format!(
                            "transition not allowed for job {job_id}: {from} -> running"
                        )));
                    }
                    let now = chrono::Utc::now().timestamp() as i32;
                    if from == JobStatus::Pending {
                        conn.execute(
                            "UPDATE jobs
                             SET status = 'running', started_at = ?1, updated_at = ?1
                             WHERE id = ?2",
                            params![now, job_id.as_str()],
                        )
                        .await?;
                    } else {
                        conn.execute(
                            "UPDATE jobs SET status = 'running', updated_at = ?1 WHERE id = ?2",
                            params![now, job_id.as_str()],
                        )
                        .await?;
                    }

                    let effective_issue_id = if let Some(exec_id) = execution_id.as_deref() {
                        conn.execute(
                            "UPDATE executions SET status = 'running' WHERE id = ?1",
                            (exec_id,),
                        )
                        .await?;
                        issue_id
                            .clone()
                            .or(load_execution_issue_id_conn(conn, exec_id).await?)
                    } else {
                        issue_id.clone()
                    };
                    if let Some(issue_id) = effective_issue_id.as_deref() {
                        crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id)
                            .await?;
                    }
                    Ok((execution_id, effective_issue_id))
                })
            })
            .await
            .map_err(|e| e.to_string())
        }
    })?;
    // Reload the full job so the jobs db-change carries the complete scoping
    // set (issue/execution/parent/project ids), not just the partial query.
    let job = run_db({
        let db = db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::jobs::queries::get_job(&db, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let _ = orch
        .services
        .emitter
        .emit("db-change", crate::notify::job_db_change(&job, "update"));
    if let Some(execution_id) = execution_id.as_deref() {
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::execution_db_change_ids(
                "update",
                execution_id,
                issue_id.as_deref(),
                &job.project_id,
            ),
        );
    }
    if let Some(issue_id) = issue_id.as_deref() {
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::issue_db_change_ids("update", issue_id, Some(&job.project_id)),
        );
    }
    Ok(())
}
