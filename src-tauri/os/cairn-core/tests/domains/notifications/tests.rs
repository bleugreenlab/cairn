use crate::notifications::oracle;
use cairn_core::notifications::*;
use std::collections::HashMap;

#[tokio::test]
async fn desktop_release_failure_stays_open_until_dismissed_or_verified_public() {
    let db = cairn_core_base::storage::migrated_test_db("notif-release-failure").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'default', 'Cairn', 'cairn', '/tmp/prj', 1, 1);
         INSERT INTO publications (id, project_id, kind, trigger, mode, state, created_at, ended_at, act_id, version)
           VALUES ('earlier', 'p', 'desktopRelease', 'accepted', 'live', 'settled', 1000, 2000, 'a1', '0.14.1'),
                  ('failed', 'p', 'desktopRelease', 'accepted', 'live', 'settled', 3000, 4000, 'a2', '0.14.1'),
                  ('shadow', 'p', 'desktopRelease', 'accepted', 'shadow', 'settled', 5000, 6000, 'a3', '0.14.1'),
                  ('other', 'p', 'desktopRelease', 'accepted', 'live', 'settled', 7000, 8000, 'a4', '0.14.0'),
                  ('retry', 'p', 'desktopRelease', 'accepted', 'live', 'running', 9000, NULL, 'a5', '0.14.1'),
                  ('other-project', 'q', 'desktopRelease', 'accepted', 'live', 'settled', 9000, 10500, 'a6', '0.14.1'),
                  ('executor', 'p', 'executor', 'manual', 'live', 'settled', 9000, 10500, NULL, NULL);
         INSERT INTO publication_legs (publication_id, target, leg, seq, builder_kind, state, reason, ended_at)
           VALUES ('earlier', 'all', 'verify', 2, 'fleet', 'succeeded', NULL, 2000),
                  -- Published, then never read back: still not released.
                  ('failed', 'all', 'publish', 1, 'fleet', 'succeeded', NULL, 3500),
                  ('failed', 'all', 'verify', 2, 'fleet', 'failed', 'releases/latest is v0.14.0', 3600),
                  ('shadow', 'aarch64-apple-darwin', 'build', 1, 'fleet', 'succeeded', NULL, 6000),
                  ('other', 'all', 'verify', 2, 'fleet', 'succeeded', NULL, 8000),
                  ('other-project', 'all', 'verify', 2, 'fleet', 'succeeded', NULL, 10500),
                  ('retry', 'all', 'verify', 2, 'fleet', 'succeeded', NULL, 10000);",
    )
    .await
    .unwrap();

    let holds = HoldRegistry::default();
    let now = RECENT_WINDOW_SECS + 10;
    let undismissed = HashMap::new();
    let dismissals = HashMap::from([("release_failed:failed".into(), now - 1)]);
    let read = |view, dismissals| read_project(&db, &db, &holds, "p", view, now, dismissals);
    let open = read(NotificationView::Open, &undismissed).await.unwrap();
    let [failure] = open.as_slice() else {
        panic!("expected only the failed live attempt, got {open:?}");
    };
    assert_eq!(failure.kind, NotificationKind::ReleaseFailed);
    assert_eq!(failure.key, "release_failed:failed");
    assert_eq!(failure.at, 4);
    assert_eq!(
        failure.summary,
        "Cairn 0.14.1 was not released and verified"
    );
    assert_eq!(failure.source_uri, "cairn://p/cairn/publish/failed");
    assert_eq!(failure.state, NotificationState::Open);

    db.execute(
        "INSERT INTO publication_legs (publication_id, target, leg, seq, builder_kind, state, ended_at)
           VALUES ('failed', 'macos-linux', 'verify', 3, 'fleet', 'succeeded', 3700)",
        (),
    )
    .await
    .unwrap();
    let partial = read(NotificationView::Open, &undismissed).await.unwrap();
    assert_eq!(partial.len(), 1);
    assert_eq!(
        partial[0].summary,
        "Cairn 0.14.1 was not released on every platform"
    );

    let dismissed = read(NotificationView::Open, &dismissals).await.unwrap();
    let [dismissed] = dismissed.as_slice() else {
        panic!("expected only the dismissed attempt, got {dismissed:?}");
    };
    assert_eq!(dismissed.key, failure.key);
    assert_eq!(dismissed.state, NotificationState::Dismissed);
    assert_eq!(dismissed.state_at, Some(now - 1));

    db.execute(
        "UPDATE publications SET state = 'settled', ended_at = 11000 WHERE id = 'retry'",
        (),
    )
    .await
    .unwrap();
    assert!(read(NotificationView::Open, &undismissed)
        .await
        .unwrap()
        .is_empty());
    let all = read(NotificationView::All, &undismissed).await.unwrap();
    let [resolved] = all.as_slice() else {
        panic!("expected only the resolved attempt, got {all:?}");
    };
    assert_eq!(resolved.key, failure.key);
    assert_eq!(resolved.state, NotificationState::Resolved);
    assert_eq!(resolved.state_at, Some(11));
}

#[test]
fn release_failures_resolve_when_verified_or_superseded() {
    use cairn_core::notifications::derive::{release_resolutions, ReleaseAttempt};
    let attempt =
        |id: &str, version: &str, rehearsal: bool, ended_at: i64, succeeded: bool| ReleaseAttempt {
            id: id.into(),
            version: version.into(),
            rehearsal,
            ended_at,
            succeeded,
            partly_released: false,
        };
    let resolved = |attempts: &[ReleaseAttempt], id: &str| {
        release_resolutions(attempts)
            .into_iter()
            .find(|(failed, _)| failed.id == id)
            .map(|(_, at)| at)
            .expect("a failed attempt")
    };
    let superseded = [
        attempt("a", "0.14.1", false, 1_000, false),
        attempt("b", "0.14.2", false, 2_000, true),
        attempt("a-retry", "0.14.1", false, 3_000, false),
    ];
    assert_eq!(resolved(&superseded, "a"), Some(2_000));
    assert_eq!(resolved(&superseded, "a-retry"), Some(3_000));
    let older = [
        attempt("a", "0.14.2", false, 1_000, false),
        attempt("b", "0.14.1", false, 2_000, true),
        attempt("r", "0.14.2", true, 3_000, true),
    ];
    assert_eq!(resolved(&older, "a"), None);
    let numeric = [
        attempt("a", "0.9.0", false, 1_000, false),
        attempt("b", "0.10.0", false, 2_000, true),
    ];
    assert_eq!(resolved(&numeric, "a"), Some(2_000));
    let rehearsals = [
        attempt("r1", "0.14.1", true, 1_000, false),
        attempt("r0", "0.14.1", true, 500, true),
        attempt("r2", "0.14.1", true, 4_000, true),
    ];
    assert_eq!(resolved(&rehearsals, "r1"), Some(4_000));
    assert_eq!(resolved(&rehearsals[..2], "r1"), None);
}

#[test]
fn the_wire_shape_is_camel_case_with_snake_case_kinds() {
    let entry = OperatorNotification {
        key: "tenet:4".into(),
        project_id: "p".into(),
        project_key: "cairn".into(),
        kind: NotificationKind::Tenet,
        at: 1,
        summary: "s".into(),
        source_uri: "cairn://p/cairn".into(),
        state: NotificationState::Open,
        state_at: None,
        action: Some(NotificationAction::Tenet {
            number: 4,
            tenet_uri: "cairn://p/cairn/tenets/4".into(),
        }),
        deferred_until: None,
        stale: false,
        headline: None,
    };
    assert_eq!(
        serde_json::to_value(&entry).unwrap(),
        serde_json::json!({
            "key": "tenet:4",
            "projectId": "p",
            "projectKey": "cairn",
            "kind": "tenet",
            "at": 1,
            "summary": "s",
            "sourceUri": "cairn://p/cairn",
            "state": "open",
            "stateAt": null,
            "action": {"kind": "tenet", "number": 4, "tenetUri": "cairn://p/cairn/tenets/4"},
        })
    );
}

#[tokio::test]
async fn an_entry_carries_the_newest_headline_about_its_issue() {
    let db =
        std::sync::Arc::new(cairn_core_base::storage::migrated_test_db("notif-headline").await);
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p-nh', 'default', 'Headlines', 'nh', '/tmp/nh', 1, 1);
         INSERT INTO threads (id, project_id, name, created_at, updated_at)
           VALUES ('nh-thread', 'p-nh', 'coord', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES
           ('nh-i7', 'p-nh', 7, 'Seven', 'active', 1, 1),
           ('nh-i8', 'p-nh', 8, 'Eight', 'active', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES
           ('nh-e7', 'build', 'nh-i7', 'p-nh', 'running', 1, 1),
           ('nh-e8', 'build', 'nh-i8', 'p-nh', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment) VALUES
           ('nh-j7', 'nh-e7', 'nh-i7', 'p-nh', 'Builder', 'running', 1, 1, 'builder'),
           ('nh-j8', 'nh-e8', 'nh-i8', 'p-nh', 'Builder', 'running', 1, 1, 'builder');
         INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('nh-s7', 'nh-j7', 1, 1), ('nh-s8', 'nh-j8', 1, 1);
         INSERT INTO runs (id, job_id, created_at, updated_at) VALUES ('nh-r7', 'nh-j7', 1, 1), ('nh-r8', 'nh-j8', 1, 1);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES
           ('nh-t7', 'nh-s7', 'nh-r7', 'nh-j7', 1, 'failed', 'initial', 10, 10, 10),
           ('nh-t8', 'nh-s8', 'nh-r8', 'nh-j8', 1, 'failed', 'initial', 20, 20, 20);
         UPDATE jobs SET current_turn_id = 'nh-t7' WHERE id = 'nh-j7';
         UPDATE jobs SET current_turn_id = 'nh-t8' WHERE id = 'nh-j8';",
    )
    .await
    .unwrap();
    let store = cairn_core_base::threads::testing::seed_record(&db, "nh-thread").await;
    for (ts, line, link) in [
        (
            "2026-11-10T01:00:00Z",
            "Older word on #7.",
            "cairn://p/nh/7",
        ),
        (
            "2026-11-10T02:00:00Z",
            "Merging #7 retires the old home.",
            "cairn://p/nh/7",
        ),
        ("2026-11-10T03:00:00Z", "Unrelated.", "cairn://p/nh/99"),
    ] {
        store
            .execute(
                "INSERT INTO headlines(ts, line, ref, until) VALUES (?1, ?2, ?3, '2099-01-01T00:00:00Z')",
                cairn_db::turso::params![ts, line, link],
            )
            .await
            .unwrap();
    }

    let entries = oracle::derive_snapshot(
        &db,
        &HoldRegistry::default(),
        "p-nh",
        1_000,
        &HashMap::new(),
    )
    .await
    .unwrap();
    let by_key: HashMap<_, _> = entries
        .iter()
        .map(|entry| (entry.key.as_str(), entry))
        .collect();
    let seven = by_key["agent_failed:nh-t7"];
    assert_eq!(
        seven.headline,
        Some(cairn_common::headlines::HeadlineAbout {
            line: "Merging #7 retires the old home.".into(),
            uri: "cairn://p/nh/t/coord/db/headlines/2".into(),
        })
    );
    assert_eq!(by_key["agent_failed:nh-t8"].headline, None);
    let wire = serde_json::to_value(seven).unwrap();
    assert_eq!(
        wire["headline"],
        serde_json::json!({"line": "Merging #7 retires the old home.", "uri": "cairn://p/nh/t/coord/db/headlines/2"})
    );
}

struct OneHold {
    name: &'static str,
    override_label: Option<&'static str>,
}

impl HoldSource for OneHold {
    fn name(&self) -> &'static str {
        self.name
    }

    fn holds(&self, _project_id: &str) -> Vec<Hold> {
        vec![Hold {
            id: "h1".into(),
            project_id: None,
            reason: "Waiting".into(),
            expected_release: None,
            override_label: self.override_label.map(str::to_string),
            source_uri: None,
            opened_at: 1,
            released_at: None,
        }]
    }
}

#[test]
fn a_hold_without_an_override_serializes_none_and_refuses_one() {
    let registry = HoldRegistry::default();
    registry.register(std::sync::Arc::new(OneHold {
        name: "warning",
        override_label: None,
    }));
    registry.register(std::sync::Arc::new(OneHold {
        name: "held",
        override_label: Some("Retry"),
    }));
    let project = ProjectRef {
        id: "workspace".into(),
        key: "Workspace".into(),
    };
    let actions: HashMap<String, serde_json::Value> = derive::holds(&registry, &project)
        .into_iter()
        .map(|entry| (entry.key, serde_json::to_value(entry.action).unwrap()))
        .collect();
    let warning = &actions["hold:warning:h1"];
    assert_eq!(warning["kind"], "hold");
    assert!(
        warning.get("overrideLabel").is_none(),
        "no override, no field: {warning}"
    );
    assert_eq!(actions["hold:held:h1"]["overrideLabel"], "Retry");
    assert!(registry
        .override_hold_for_test("warning", "h1")
        .unwrap_err()
        .contains("offers no override"));
}

#[tokio::test]
async fn a_workspace_hold_is_listed_once_with_or_without_a_project() {
    let db = std::sync::Arc::new(
        cairn_core_base::storage::migrated_test_db("notif-workspace-hold").await,
    );
    let orch = crate::notifications::stored_tests::test_orchestrator(db.clone());
    orch.register_hold_source(std::sync::Arc::new(OneHold {
        name: "account",
        override_label: None,
    }));
    let listed = |project: Option<&'static str>| {
        let orch = &orch;
        async move {
            list_operator_notifications(orch, NotificationView::Open, project)
                .await
                .unwrap()
                .into_iter()
                .filter(|entry| entry.key == "hold:account:h1")
                .map(|entry| entry.project_id)
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(listed(None).await, ["workspace"]);

    db.execute_script(cairn_db::storage::TEST_PROJECT_SQL)
        .await
        .unwrap();
    let project = db
        .query_opt_text(
            "SELECT id FROM projects WHERE id <> 'workspace' LIMIT 1",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(listed(None).await, ["workspace"]);

    let earlier = Dismissal {
        project_id: project,
        entry_key: "hold:account:h1".into(),
    };
    dismiss_operator_notifications(&orch, &[earlier])
        .await
        .unwrap();
    assert!(listed(None).await.is_empty());
}

#[tokio::test]
async fn a_job_blocked_on_its_missing_output_is_not_an_entry() {
    let db = cairn_core_base::storage::migrated_test_db("notif-missing-output").await;
    cairn_core::execution::missing_output::testing::seed_blocked_planner(
        &db, "i4", 4, "j-plan", 500,
    )
    .await;
    let derive = || async {
        oracle::derive_snapshot(
            &db,
            &HoldRegistry::default(),
            "p",
            500 + 30 * 86_400,
            &HashMap::new(),
        )
        .await
        .unwrap()
    };

    let entries = derive().await;
    assert!(entries.is_empty(), "{entries:#?}");

    db.execute(
        "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
         VALUES ('a1', 'j-plan', 'plan', '{}', 1, 'plan', 0, 600, 600)",
        (),
    )
    .await
    .unwrap();
    let entries = derive().await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].kind, NotificationKind::AwaitingReview);
    assert_eq!(entries[0].summary, "#4 Plan the backoff");
    db.execute(
        "UPDATE issues SET title = ?1 WHERE id = 'i4'",
        ("é".repeat(180),),
    )
    .await
    .unwrap();
    assert_eq!(
        derive().await[0].summary,
        format!("#4 {}…", "é".repeat(156))
    );
    db.execute_script(
        "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
         VALUES ('owner', 'p', 'design', 'active', 1, 1);
         UPDATE issues SET parent_thread_id = 'owner' WHERE id = 'i4';",
    )
    .await
    .unwrap();
    assert!(derive().await.is_empty());
}

#[tokio::test]
async fn a_threads_non_blocking_question_stays_open_across_turns_and_resolves_every_way() {
    let db = cairn_core_base::storage::migrated_test_db("notif-thread-question").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p-tq', 'default', 'Q', 'tq', '/tmp/tq', 1, 1);
         INSERT INTO threads (id, project_id, name, created_at, updated_at)
           VALUES ('tq-thread', 'p-tq', 'platform', 1, 1);
         INSERT INTO executions (id, recipe_id, project_id, status, started_at, seq)
           VALUES ('tq-e', 'thread', 'p-tq', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
           VALUES ('tq-job', 'tq-e', 'tq-thread', 'p-tq', 'running', 'thread', 'thread', 1, 1);
         INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('tq-s', 'tq-job', 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('tq-run', 'tq-job', 'tq-s', 'live', 1, 1);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('tq-t1', 'tq-s', 'tq-run', 'tq-job', 1, 'completed', 'initial', 1, 1),
                  ('tq-t2', 'tq-s', 'tq-run', 'tq-job', 2, 'running', 'user_message', 2, 2);
         UPDATE jobs SET current_turn_id = 'tq-t2' WHERE id = 'tq-job';
         INSERT INTO prompts (id, run_id, job_id, questions, created_at, turn_id, uri_segment, background, context)
           VALUES ('tq-p1', 'tq-run', 'tq-job', '[{\"question\":\"Merge #4382?\"}]', 10, 'tq-t1', 'q-1', 1, 'About cairn://p/tq/4382');
         INSERT INTO prompts (id, run_id, job_id, questions, created_at, turn_id, uri_segment, background)
           VALUES ('tq-p2', 'tq-run', 'tq-job', '[{\"question\":\"Blocking, on an old turn?\"}]', 11, 'tq-t1', 'q-2', 0);",
    )
    .await
    .unwrap();
    let derive = || async {
        oracle::derive_snapshot(
            &db,
            &HoldRegistry::default(),
            "p-tq",
            1_000,
            &HashMap::new(),
        )
        .await
        .unwrap()
    };
    let question = |entries: &[OperatorNotification]| {
        entries
            .iter()
            .find(|entry| entry.key == "question:tq-p1")
            .cloned()
    };

    let entries = derive().await;
    assert!(
        !entries.iter().any(|entry| entry.key == "question:tq-p2"),
        "a blocking question holds only its current turn: {entries:#?}"
    );
    let entry = question(&entries).expect("the non-blocking question is listed");
    assert_eq!(entry.state, NotificationState::Open);
    assert_eq!(entry.summary, "thread platform asks: Merge #4382?");
    assert_eq!(entry.source_uri, "cairn://p/tq/t/platform");
    assert_eq!(
        entry.action,
        Some(NotificationAction::Question {
            prompt_id: "tq-p1".into(),
            run_id: "tq-run".into(),
            questions: "[{\"question\":\"Merge #4382?\"}]".into(),
            uri: Some("cairn://p/tq/t/platform/questions/q-1".into()),
            context: Some("About cairn://p/tq/4382".into()),
        })
    );

    for close in [
        "UPDATE prompts SET response = '[{\"index\":0,\"answer\":\"yes\"}]', answered_at = 20 WHERE id = 'tq-p1'",
        "UPDATE prompts SET response = '{\"form\":\"handled\"}', answered_at = 20 WHERE id = 'tq-p1'",
        "UPDATE prompts SET response = '{\"form\":\"moot\",\"condition\":{\"id\":\"c\",\"reason\":\"merged\"}}', answered_at = 20 WHERE id = 'tq-p1'",
        "UPDATE prompts SET withdrawn_at = 20, withdrawn_cause = 'retracted' WHERE id = 'tq-p1'",
    ] {
        db.execute(close, ()).await.unwrap();
        let entry = question(&derive().await).expect("a resolved question is still listed recently");
        assert_eq!(entry.state, NotificationState::Resolved, "{close}");
        assert_eq!(entry.state_at, Some(20), "{close}");
        db.execute(
            "UPDATE prompts SET response = NULL, answered_at = NULL, withdrawn_at = NULL, withdrawn_cause = NULL WHERE id = 'tq-p1'",
            (),
        )
        .await
        .unwrap();
    }
}
