use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::issues::status::*;
use cairn_core::transitions::Resolution;
use cairn_core::{internal::orchestrator::Orchestrator, issues::crud};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

fn snapshot_json() -> String {
    serde_json::json!({
        "recipe": {
            "id": "r", "name": "R", "description": null, "trigger": "manual",
            "nodes": [
                {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                {"id": "planner", "nodeType": "agent", "name": "Planner", "position": {"x": 0.0, "y": 0.0}},
                {"id": "coordinator", "nodeType": "agent", "name": "Coordinator", "position": {"x": 0.0, "y": 0.0}},
                {"id": "followup", "nodeType": "agent", "name": "Followup", "position": {"x": 0.0, "y": 0.0}},
                {"id": "qa", "nodeType": "agent", "name": "QA", "position": {"x": 0.0, "y": 0.0}},
                {"id": "reviewed", "nodeType": "agent", "name": "Reviewed", "position": {"x": 0.0, "y": 0.0}},
                {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
            ],
            "edges": []
        },
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": "issue-t", "projectId": "p-t", "triggerType": "manual"},
        "delegatedPackets": [], "createdAt": 1
    })
    .to_string()
}

async fn orch_with_execution() -> Orchestrator {
    let db = cairn_core_base::storage::migrated_test_db("issue-status-projection.db").await;
    db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('p-t', 'w', 'Proj', 'projt', '/tmp/projt', 1, 1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
         VALUES('issue-t', 'p-t', 1, 'Issue', 'active', 'active', 'none', 1, 1);
        ",
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle, snapshot)
         VALUES ('e-old', 'r', 'issue-t', 'p-t', 'cancelled', 1, 1, 'superseded', ?1),
                ('e-t', 'r', 'issue-t', 'p-t', 'running', 2, 2, 'canonical', ?1)",
        params![snapshot_json()],
    )
    .await
    .unwrap();
    db.execute_script(
        "
        INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
         VALUES('builder', 'e-t', 'builder', 'issue-t', 'p-t', 'builder', 'builder', 'running', 's-builder', 1, 1),
               ('planner', 'e-t', 'planner', 'issue-t', 'p-t', 'planner', 'planner', 'complete', 's-planner', 1, 1),
               ('coordinator', 'e-t', 'coordinator', 'issue-t', 'p-t', 'coordinator', 'coordinator', 'idle', 's-coordinator', 1, 1),
               ('followup', 'e-t', 'followup', 'issue-t', 'p-t', 'followup', 'followup', 'running', 's-followup', 1, 1),
               ('builder-attempt-1', 'e-t', 'builder', 'issue-t', 'p-t', 'builder', 'builder-1', 'cancelled', 's-attempt-1', 0, 0),
               ('archived', 'e-t', 'removed', 'issue-t', 'p-t', 'removed', 'removed', 'cancelled', NULL, 1, 1),
               ('old-builder', 'e-old', 'builder', 'issue-t', 'p-t', 'builder', 'builder', 'cancelled', NULL, 1, 1),
               ('qa', 'e-t', 'qa', 'issue-t', 'p-t', 'qa', 'qa', 'failed', 's-qa', 1, 1),
               ('reviewed', 'e-t', 'reviewed', 'issue-t', 'p-t', 'reviewed', 'reviewed', 'complete', 's-reviewed', 1, 1);
        INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
         VALUES('s-builder', 'builder', 'claude', 'open', 1, 1, 1),
               ('s-planner', 'planner', 'claude', 'open', 1, 1, 1),
               ('s-coordinator', 'coordinator', 'claude', 'open', 1, 1, 1),
               ('s-followup', 'followup', 'claude', 'open', 1, 1, 1),
               ('s-attempt-1', 'builder-attempt-1', 'claude', 'closed', 1, 0, 0),
               ('s-qa', 'qa', 'claude', 'open', 1, 1, 1),
               ('s-reviewed', 'reviewed', 'claude', 'open', 1, 1, 1);
        INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at)
         VALUES('t-builder', 's-builder', 'builder', 1, 'interrupted', 'initial', 1, 2, 2),
               ('t-planner', 's-planner', 'planner', 1, 'complete', 'initial', 1, 2, 2),
               ('t-coordinator', 's-coordinator', 'coordinator', 1, 'complete', 'initial', 1, 2, 2),
               ('t-followup-1', 's-followup', 'followup', 1, 'complete', 'initial', 1, 2, 2),
               ('t-attempt-1', 's-attempt-1', 'builder-attempt-1', 1, 'complete', 'initial', 0, 0, 0),
               ('t-qa', 's-qa', 'qa', 1, 'failed', 'initial', 1, 2, 2),
               ('t-reviewed', 's-reviewed', 'reviewed', 1, 'complete', 'initial', 1, 2, 2);
        INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
         VALUES('t-followup-2', 's-followup', 'followup', 2, 'running', 'follow_up', 3, 3);
        ",
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE sessions SET backend_id = 'native-builder' WHERE id = 's-builder'",
        (),
    )
    .await
    .unwrap();

    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

async fn text(orch: &Orchestrator, sql: &str, id: &str) -> Option<String> {
    orch.db
        .local
        .query_opt_text(sql, params![id])
        .await
        .unwrap()
}

async fn unsettled_jobs(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM jobs WHERE issue_id = 'issue-t'
               AND status IN ('running', 'pending', 'idle', 'blocked')",
            (),
        )
        .await
        .unwrap()
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_terminal_resolution_settles_every_job() {
    for resolution in [Resolution::Merged, Resolution::Closed] {
        let orch = orch_with_execution().await;
        let db = orch.db.local.clone();
        resolve_terminal(&orch, &db, "issue-t", resolution, StopFailure::Refuses)
            .await
            .expect("the resolution lands");

        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id = ?1", "builder")
                .await
                .as_deref(),
            Some("cancelled"),
            "{resolution:?}"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id = ?1", "planner")
                .await
                .as_deref(),
            Some("complete"),
            "{resolution:?}"
        );
        for (job, expected, why) in [
            (
                "coordinator",
                "complete",
                "an idle coordinator whose work completed settles Complete, not the stop's archive",
            ),
            (
                "followup",
                "complete",
                "a follow-up interrupted by the stop leaves the earlier completion standing",
            ),
            (
                "builder-attempt-1",
                "cancelled",
                "a restart archive is never re-derived",
            ),
        ] {
            assert_eq!(
                text(&orch, "SELECT status FROM jobs WHERE id = ?1", job)
                    .await
                    .as_deref(),
                Some(expected),
                "{resolution:?}: {why}"
            );
        }
        for session in ["s-builder", "s-planner"] {
            assert_eq!(
                text(&orch, "SELECT status FROM sessions WHERE id = ?1", session)
                    .await
                    .as_deref(),
                Some("closed"),
                "{resolution:?} {session}"
            );
        }
        let reason = match resolution {
            Resolution::Merged => "issue_merged",
            Resolution::Closed => "issue_closed",
            Resolution::Done => "issue_done",
        };
        for session in [
            "s-builder",
            "s-coordinator",
            "s-followup",
            "s-planner",
            "s-qa",
            "s-reviewed",
        ] {
            assert_eq!(
                text(
                    &orch,
                    "SELECT terminal_reason FROM sessions WHERE id = ?1",
                    session
                )
                .await
                .as_deref(),
                Some(reason),
                "{resolution:?} {session}"
            );
            assert!(
                orch.db
                    .local
                    .query_opt_i64(
                        "SELECT closed_at FROM sessions WHERE id = ?1",
                        params![session],
                    )
                    .await
                    .unwrap()
                    .is_some(),
                "{resolution:?} {session} records when it closed"
            );
        }
        assert_eq!(unsettled_jobs(&orch).await, 0, "{resolution:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopening_lifts_only_what_the_resolution_cancelled() {
    let orch = orch_with_execution().await;
    let db = orch.db.local.clone();
    resolve_terminal(
        &orch,
        &db,
        "issue-t",
        Resolution::Merged,
        StopFailure::Refuses,
    )
    .await
    .expect("the resolution lands");
    assert_eq!(
        text(&orch, "SELECT status FROM jobs WHERE id = ?1", "builder")
            .await
            .as_deref(),
        Some("cancelled")
    );

    update_status(&orch, "issue-t", "backlog", ResolutionActor::User)
        .await
        .expect("reopening is always allowed");

    assert_eq!(
        text(&orch, "SELECT status FROM jobs WHERE id = ?1", "builder")
            .await
            .as_deref(),
        Some("pending"),
        "an interrupted builder rests resumable again, exactly as on an active issue"
    );
    assert_eq!(
        text(
            &orch,
            "SELECT completed_at FROM jobs WHERE id = ?1",
            "builder"
        )
        .await,
        None,
        "a lifted job is no longer completed"
    );
    assert_eq!(
        text(&orch, "SELECT status FROM jobs WHERE id = ?1", "planner")
            .await
            .as_deref(),
        Some("complete")
    );
    assert_eq!(
        text(&orch, "SELECT status FROM jobs WHERE id = ?1", "archived")
            .await
            .as_deref(),
        Some("cancelled"),
        "a job archived by node removal stays archived"
    );
    assert_eq!(
        text(
            &orch,
            "SELECT status FROM jobs WHERE id = ?1",
            "old-builder"
        )
        .await
        .as_deref(),
        Some("cancelled"),
        "a superseded execution's job stays frozen"
    );
    assert_eq!(
        text(
            &orch,
            "SELECT status FROM jobs WHERE id = ?1",
            "builder-attempt-1"
        )
        .await
        .as_deref(),
        Some("cancelled"),
        "a restart archive stays archived"
    );

    for (job, closed) in [
        ("builder", "s-builder"),
        ("planner", "s-planner"),
        ("qa", "s-qa"),
        ("reviewed", "s-reviewed"),
    ] {
        let current = text(
            &orch,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            job,
        )
        .await
        .expect("the job points at a session");
        assert_ne!(current, closed, "{job} moved off its closed session");
        assert_eq!(
            text(
                &orch,
                "SELECT status || ':' || parent_session_id FROM sessions WHERE id = ?1",
                &current
            )
            .await
            .as_deref(),
            Some(format!("open:{closed}").as_str()),
            "{job}'s successor is open and descends from the closed session"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status || ':' || terminal_reason || ':' || replaced_by_id
                   FROM sessions WHERE id = ?1",
                closed
            )
            .await
            .as_deref(),
            Some(format!("closed:issue_merged:{current}").as_str()),
            "{job}'s closed session keeps its reason"
        );
    }
    for (job, session) in [
        ("archived", None),
        ("old-builder", None),
        ("builder-attempt-1", Some("s-attempt-1")),
    ] {
        assert_eq!(
            text(
                &orch,
                "SELECT current_session_id FROM jobs WHERE id = ?1",
                job
            )
            .await
            .as_deref(),
            session,
            "{job} is not continued"
        );
    }

    let builder_session = text(
        &orch,
        "SELECT current_session_id FROM jobs WHERE id = ?1",
        "builder",
    )
    .await
    .unwrap();
    let (prepared, start, _) =
        cairn_core::execution::jobs::prepare_session_for_test(db.clone(), "builder", 10)
            .await
            .expect("the builder's session prepares");
    assert_eq!(prepared, builder_session);
    assert!(
        matches!(
            &start,
            cairn_core::SessionStart::Fork { session_id, source_backend_id }
                if session_id == &builder_session && source_backend_id == "native-builder"
        ),
        "{start:?}"
    );
    for job in ["planner", "qa", "reviewed"] {
        assert!(
            !cairn_core::execution::jobs::current_session_refuses_turns(&db, job).await,
            "{job}'s current session takes a turn"
        );
    }
}

#[tokio::test]
async fn the_migration_closes_the_sessions_of_cancelled_jobs() {
    use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(dir.path().join("cancelled-sessions.db"))
        .await
        .unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != "close_sessions_of_cancelled_jobs")
        .copied()
        .collect::<Vec<_>>();
    assert!(
        before.len() < TURSO_MIGRATIONS.len(),
        "the migration must be in the lineage"
    );
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('p', 'w', 'P', 'p', '/tmp/p', 1, 1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
         VALUES('merged', 'p', 1, 'M', 'merged', 'merged', 'none', 1, 1),
               ('closed', 'p', 2, 'C', 'closed', 'closed', 'none', 1, 1),
               ('open', 'p', 3, 'O', 'active', 'active', 'none', 1, 1);
        INSERT INTO jobs(id, project_id, issue_id, status, completed_at, created_at, updated_at)
         VALUES('on-merged', 'p', 'merged', 'cancelled', 50, 1, 1),
               ('on-closed', 'p', 'closed', 'cancelled', 60, 1, 1),
               ('no-issue', 'p', NULL, 'cancelled', NULL, 1, 1),
               ('two-open', 'p', 'merged', 'cancelled', 70, 1, 1),
               ('live', 'p', 'open', 'running', NULL, 1, 1),
               ('done', 'p', 'merged', 'complete', 80, 1, 1);
        INSERT INTO sessions(id, job_id, backend, status, terminal_reason, sequence, created_at, updated_at)
         VALUES('s-merged', 'on-merged', 'claude', 'open', NULL, 1, 1, 1),
               ('s-closed', 'on-closed', 'claude', 'open', NULL, 1, 1, 1),
               ('s-no-issue', 'no-issue', 'claude', 'open', NULL, 1, 1, 1),
               ('s-two-a', 'two-open', 'claude', 'open', NULL, 1, 1, 1),
               ('s-two-b', 'two-open', 'claude', 'open', NULL, 2, 1, 1),
               ('s-earlier', 'on-merged', 'claude', 'closed', 'rotated_reseed', 1, 1, 1),
               ('s-live', 'live', 'claude', 'open', NULL, 1, 1, 1),
               ('s-done', 'done', 'claude', 'open', NULL, 1, 1, 1);
        ",
    )
    .await
    .unwrap();

    MigrationRunner::new(
        TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != "close_sessions_on_resolved_issues")
            .copied()
            .collect::<Vec<_>>(),
    )
    .run(&db)
    .await
    .unwrap();

    for (session, expected) in [
        ("s-merged", "closed:issue_merged:50"),
        ("s-closed", "closed:issue_closed:60"),
        ("s-two-a", "closed:issue_merged:70"),
        ("s-two-b", "closed:issue_merged:70"),
        ("s-earlier", "closed:rotated_reseed:"),
        ("s-live", "open::"),
        ("s-done", "open::"),
    ] {
        assert_eq!(
            db.query_opt_text(
                "SELECT status || ':' || COALESCE(terminal_reason, '') || ':' || COALESCE(closed_at, '')
                   FROM sessions WHERE id = ?1",
                params![session],
            )
            .await
            .unwrap()
            .as_deref(),
            Some(expected),
            "{session}"
        );
    }
    assert_eq!(
        db.query_opt_text(
            "SELECT status || ':' || terminal_reason || ':' || (closed_at IS NOT NULL)
               FROM sessions WHERE id = 's-no-issue'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("closed:job_cancelled:1"),
        "a job with no issue closes as job_cancelled, stamped with the migration's time"
    );
}

#[tokio::test]
async fn the_migration_closes_the_sessions_of_resolved_issues() {
    use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(dir.path().join("resolved-sessions.db"))
        .await
        .unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != "close_sessions_on_resolved_issues")
        .copied()
        .collect::<Vec<_>>();
    assert!(
        before.len() < TURSO_MIGRATIONS.len(),
        "the migration must be in the lineage"
    );
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('p', 'w', 'P', 'p', '/tmp/p', 1, 1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, merged_at, closed_at, completed_at, created_at, updated_at)
         VALUES('merged', 'p', 1, 'M', 'merged', 'merged', 'none', 100, NULL, 101, 1, 1),
               ('closed', 'p', 2, 'C', 'closed', 'closed', 'none', NULL, 200, 201, 1, 1),
               ('merged-bare', 'p', 3, 'MB', 'merged', 'merged', 'none', NULL, NULL, 300, 1, 1),
               ('closed-unstamped', 'p', 4, 'CU', 'closed', 'closed', 'none', NULL, NULL, NULL, 1, 1),
               ('open', 'p', 5, 'O', 'active', 'active', 'none', NULL, NULL, NULL, 1, 1);
        INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
         VALUES('complete', 'p', 'merged', 'complete', 1, 1),
               ('failed', 'p', 'closed', 'failed', 1, 1),
               ('pending', 'p', 'merged', 'pending', 1, 1),
               ('bare', 'p', 'merged-bare', 'complete', 1, 1),
               ('unstamped', 'p', 'closed-unstamped', 'failed', 1, 1),
               ('live', 'p', 'open', 'running', 1, 1);
        INSERT INTO sessions(id, job_id, backend, status, terminal_reason, closed_at, sequence, created_at, updated_at)
         VALUES('s-complete', 'complete', 'claude', 'open', NULL, NULL, 1, 1, 1),
               ('s-failed', 'failed', 'claude', 'open', NULL, NULL, 1, 1, 1),
               ('s-pending', 'pending', 'claude', 'open', NULL, NULL, 1, 1, 1),
               ('s-bare', 'bare', 'claude', 'open', NULL, NULL, 1, 1, 1),
               ('s-unstamped', 'unstamped', 'claude', 'open', NULL, NULL, 1, 1, 1),
               ('s-earlier', 'complete', 'claude', 'closed', 'rotated_reseed', 5, 0, 1, 1),
               ('s-live', 'live', 'claude', 'open', NULL, NULL, 1, 1, 1);
        ",
    )
    .await
    .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();

    for (session, expected, why) in [
        ("s-complete", "closed:issue_merged:100", "a complete job"),
        ("s-failed", "closed:issue_closed:200", "a failed job"),
        ("s-pending", "closed:issue_merged:100", "a pending stray"),
        (
            "s-bare",
            "closed:issue_merged:300",
            "falls back to the issue's completion time",
        ),
        ("s-earlier", "closed:rotated_reseed:5", "already closed"),
        ("s-live", "open::", "an active issue's work"),
    ] {
        assert_eq!(
            db.query_opt_text(
                "SELECT status || ':' || COALESCE(terminal_reason, '') || ':' || COALESCE(closed_at, '')
                   FROM sessions WHERE id = ?1",
                params![session],
            )
            .await
            .unwrap()
            .as_deref(),
            Some(expected),
            "{session}: {why}"
        );
    }
    assert_eq!(
        db.query_opt_text(
            "SELECT status || ':' || terminal_reason || ':' || (closed_at IS NOT NULL)
               FROM sessions WHERE id = 's-unstamped'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("closed:issue_closed:1"),
        "an issue with no resolution time closes stamped with the migration's time"
    );
}

struct FixedClock(i64);

impl cairn_core_base::services::Clock for FixedClock {
    fn now(&self) -> i64 {
        self.0
    }
    fn now_u64(&self) -> u64 {
        self.0 as u64
    }
}

async fn push_state(db: &LocalDb, id: &str) -> String {
    db.query_opt_text(
        "SELECT COALESCE(delivered_event_id, '') || ':' || COALESCE(retired_at, '') || ':'
                || COALESCE(retirement_reason, '')
           FROM attention_pushes WHERE id = ?1",
        params![id.to_string()],
    )
    .await
    .unwrap()
    .unwrap_or_else(|| panic!("push {id} is missing"))
}

async fn ids(db: &LocalDb, sql: &str) -> Vec<String> {
    let sql = sql.to_string();
    db.read(move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, ()).await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row.text(0)?);
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn a_resolution_retires_its_issues_review_pushes() {
    use cairn_attention::push::{push, Boundary, Wake};
    let db = cairn_core_base::storage::migrated_test_db("resolution-retires-reviews.db").await;
    db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('p', 'w', 'P', 'Proj', '/tmp/p', 1, 1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
         VALUES('one', 'p', 1, 'One', 'active', 'active', 'none', 1, 1),
               ('two', 'p', 2, 'Two', 'active', 'active', 'none', 1, 1);
        INSERT INTO jobs(id, project_id, status, created_at, updated_at)
         VALUES('watcher', 'p', 'running', 1, 1),
               ('other', 'p', 'running', 1, 1);
        INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at, delivered_event_id)
         VALUES('pending', 'watcher', 'cairn://p/proj/1/1/builder/create-pr', 'wake', 'event', 'review:cairn://p/proj/1', 1, NULL),
               ('delivered', 'other', 'cairn://p/proj/1/1/builder/create-pr', 'wake', 'event', 'review:cairn://p/proj/1', 1, 'ev-1'),
               ('sibling', 'watcher', 'cairn://p/proj/2/1/builder/create-pr', 'wake', 'event', 'review:cairn://p/proj/2', 1, NULL),
               ('question', 'watcher', 'cairn://p/proj/1/1/builder/questions/q', 'wake', 'event', 'question:cairn://p/proj/1/1/builder/questions/q', 1, NULL);
        ",
    )
    .await
    .unwrap();

    crud::resolve(&db, &FixedClock(500), "one", Resolution::Merged, "device")
        .await
        .unwrap();

    for (id, expected, why) in [
        (
            "pending",
            ":500:review_resolved",
            "the resolved issue's pending review",
        ),
        (
            "delivered",
            "ev-1:500:review_resolved",
            "a delivered review is still an obligation the channel router \
             carries until it is retired, so resolution retires it too",
        ),
        ("sibling", "::", "another issue's review"),
        (
            "question",
            "::",
            "an ask on a resolved issue is suspended, not retired",
        ),
    ] {
        assert_eq!(push_state(&db, id).await, expected, "{id}: {why}");
    }

    crud::unresolve(&db, &FixedClock(600), "one").await.unwrap();
    assert_eq!(
        push_state(&db, "pending").await,
        ":500:review_resolved",
        "a reopen does not resurrect the retired push"
    );

    let (fresh, _) = push(
        &db,
        "watcher",
        "cairn://p/Proj/1/1/builder/create-pr",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/Proj/1",
    )
    .await
    .unwrap();
    assert_ne!(fresh, "pending", "the next review is a new row");
    assert_eq!(push_state(&db, &fresh).await, "::");
    assert_eq!(push_state(&db, "pending").await, ":500:review_resolved");
}

#[tokio::test]
async fn the_migration_retires_review_pushes_of_resolved_issues() {
    use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
    for name in [
        "retire_review_pushes_of_resolved_issues",
        "retire_late_reviews_of_resolved_issues",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(dir.path().join("resolved-review-pushes.db"))
            .await
            .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        assert!(
            before.len() < TURSO_MIGRATIONS.len(),
            "the migration must be in the lineage"
        );
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('p', 'w', 'P', 'p', '/tmp/p', 1, 1),
               ('q', 'w', 'Q', 'q', '/tmp/q', 1, 1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
         VALUES('merged', 'p', 1, 'M', 'merged', 'merged', 'none', 1, 1),
               ('closed', 'p', 2, 'C', 'closed', 'closed', 'none', 1, 1),
               ('active', 'p', 3, 'A', 'active', 'active', 'none', 1, 1),
               ('failed', 'p', 4, 'F', 'failed', 'failed', 'none', 1, 1),
               ('other-project', 'q', 1, 'Q', 'active', 'active', 'none', 1, 1);
        INSERT INTO jobs(id, project_id, status, created_at, updated_at)
         VALUES('watcher', 'p', 'running', 1, 1),
               ('other', 'p', 'running', 1, 1);
        INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at, delivered_event_id, retired_at, retirement_reason)
         VALUES('r-merged', 'watcher', 'cairn://p/p/1', 'wake', 'event', 'review:cairn://p/p/1', 1, NULL, NULL, NULL),
               ('r-closed', 'watcher', 'cairn://p/p/2', 'wake', 'event', 'review:cairn://p/p/2', 1, NULL, NULL, NULL),
               ('r-active', 'watcher', 'cairn://p/p/3', 'wake', 'event', 'review:cairn://p/p/3', 1, NULL, NULL, NULL),
               ('r-failed', 'watcher', 'cairn://p/p/4', 'wake', 'event', 'review:cairn://p/p/4', 1, NULL, NULL, NULL),
               ('r-other-project', 'watcher', 'cairn://p/q/1', 'wake', 'event', 'review:cairn://p/q/1', 1, NULL, NULL, NULL),
               ('r-delivered', 'other', 'cairn://p/p/1', 'wake', 'event', 'review:cairn://p/p/1', 1, 'ev-1', NULL, NULL),
               ('r-retired', 'other', 'cairn://p/p/2', 'wake', 'event', 'review:cairn://p/p/2', 1, NULL, 5, 'review_resolved'),
               ('q-merged', 'watcher', 'cairn://p/p/1/1/builder/questions/q', 'wake', 'event', 'question:cairn://p/p/1/1/builder/questions/q', 1, NULL, NULL, NULL),
               ('resolved-merged', 'watcher', 'cairn://p/p/1', 'wake', 'event', 'resolved:cairn://p/p/1', 1, NULL, NULL, NULL);
        ",
    )
    .await
    .unwrap();

        const AUDIT: &str = concat!("SELECT p.id FROM attention_pushes p
        JOIN issues i ON p.key = 'review:cairn://p/' || (SELECT key FROM projects WHERE id = i.project_id) || '/' || i.number
       WHERE p.delivered_event_id IS NULL AND p.retired_at IS NULL AND i.status IN (", cairn_db::resolved_issue_statuses_sql!(), ")
       ORDER BY p.id");
        let selected = ids(&db, AUDIT).await;
        assert_eq!(selected, vec!["r-closed", "r-merged"]);

        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            ids(
                &db,
                "SELECT id FROM attention_pushes
              WHERE retirement_reason = 'review_resolved' AND retired_at IS NOT NULL
                AND id <> 'r-retired' ORDER BY id"
            )
            .await,
            selected,
            "exactly the audited rows retire"
        );
        assert!(ids(&db, AUDIT).await.is_empty());
        for (id, expected) in [
            ("r-active", "::"),
            ("r-failed", "::"),
            ("r-other-project", "::"),
            ("r-delivered", "ev-1::"),
            ("r-retired", ":5:review_resolved"),
            ("q-merged", "::"),
            ("resolved-merged", "::"),
        ] {
            assert_eq!(push_state(&db, id).await, expected, "{id}");
        }
        assert_eq!(
            ids(&db, "SELECT id FROM attention_pushes").await.len(),
            9,
            "nothing is deleted"
        );
    }
}
