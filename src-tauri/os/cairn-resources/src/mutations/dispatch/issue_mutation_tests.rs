use super::*;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::issues::crud as issue_crud;
use cairn_core::models::{CommentSource, CreateComment, CreateIssue, CreateProject, IssueStatus};
use cairn_core_base::db::DbState;
use cairn_core_base::issues::comments;
use cairn_core_base::projects::crud as project_crud;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::RealClock;
use cairn_core_base::storage::{LocalDb, PostScope, SearchIndex};
use cairn_fleet::handle::ListenerFleetExt as _;
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::handle::TestingFleetExt as _;
use std::sync::Arc;

pub(super) async fn seeded_orch() -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
        .await
        .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::test_support::test_surface_ports(),
    )
    .provider_test_keys()
    .build()
}

async fn preview(orch: &Orchestrator, item: &ChangeItem) -> ResourceMutationResult<String> {
    dispatch_resource_change(orch, &request(), 0, item, true)
        .await
        .map(|change| change.summary)
}

#[tokio::test]
async fn route_preview_performs_apply_validation_without_writing() {
    let orch = seeded_orch().await;
    seed_issue(&orch).await;
    let route_path = orch.config_dir.join("routes/valid.yaml");

    preview(
        &orch,
        &change_item(
            "cairn://routes",
            ChangeMode::Create,
            Some(serde_json::json!({"definition": {
                "name": "",
                "description": "invalid",
                "when": [{"fact": "attention"}],
                "to": {"kind": "message", "target": "cairn://p/cairn"}
            }})),
        ),
    )
    .await
    .unwrap_err();

    preview(
        &orch,
        &change_item(
            "cairn://routes",
            ChangeMode::Create,
            Some(serde_json::json!({"definition": {
                "name": "Missing target",
                "description": "invalid",
                "when": [{"fact": "attention"}],
                "to": {"kind": "message", "target": "cairn://p/MISSING"}
            }})),
        ),
    )
    .await
    .unwrap_err();

    preview(
        &orch,
        &change_item(
            "cairn://routes",
            ChangeMode::Create,
            Some(serde_json::json!({"definition": {
                "name": "Valid",
                "description": "valid",
                "when": [{"fact": "attention"}],
                "to": {"kind": "message", "target": "cairn://p/cairn"}
            }})),
        ),
    )
    .await
    .unwrap();
    assert!(
        !route_path.exists(),
        "preview must not write the route file"
    );
}

#[tokio::test]
async fn a_message_to_a_merged_issue_is_recorded_and_says_nobody_will_read_it() {
    let orch = seeded_orch().await;
    let (_, number) = seed_issue(&orch).await;
    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"status": "merged"})),
        ),
    )
    .await
    .unwrap();

    let summary = apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}/messages"),
            ChangeMode::Append,
            Some(serde_json::json!({"content": "too late"})),
        ),
    )
    .await
    .unwrap();
    let summary = format!("{summary:?}");
    assert!(
        summary.contains("Appended message to issue channel")
            && summary.contains("(merged)")
            && summary.contains("no agent will read it")
            && summary.contains(&format!("cairn://p/cairn/{number}/executions")),
        "{summary}"
    );
    let stored = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM messages WHERE content = 'too late'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(stored, Some(1));
}

#[tokio::test]
async fn a_direct_message_to_a_merged_issues_agent_lands_on_the_issue_log() {
    let orch = seeded_orch().await;
    let (_, number) = seed_issue(&orch).await;
    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"status": "merged"})),
        ),
    )
    .await
    .unwrap();

    let summary = apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}/1/builder/messages"),
            ChangeMode::Append,
            Some(serde_json::json!({"content": "too late"})),
        ),
    )
    .await
    .unwrap();
    let summary = format!("{summary:?}");
    assert!(
        summary.contains("its issue's message log")
            && summary.contains(&format!("cairn://p/cairn/{number}/executions")),
        "{summary}"
    );
}

async fn seed_checks_node(orch: &Orchestrator, thread_home: bool) -> (String, String, i32) {
    let (issue_id, number) = seed_issue(orch).await;
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               SELECT 'exec-checks','recipe',id,project_id,'running',1,1 FROM issues WHERE id='{issue_id}';
             INSERT INTO jobs(id, execution_id, project_id, issue_id, status, uri_segment, node_name, branch, created_at, updated_at)
               SELECT 'job-checks','exec-checks',project_id,id,'running','builder','builder','agent/test',1,1
               FROM issues WHERE id='{issue_id}';"
        ))
        .await
        .unwrap();
    if thread_home {
        orch.db
            .local
            .execute_script(format!(
                "INSERT INTO threads (id, project_id, name, created_at, updated_at)
                   SELECT 't-checks', project_id, 'checks-home', 1, 1 FROM issues WHERE id='{issue_id}';
                 UPDATE jobs SET thread_id = 't-checks' WHERE id = 'job-checks';"
            ))
            .await
            .unwrap();
    }
    (
        format!("cairn://p/cairn/{number}/1/builder/wakes"),
        format!("cairn://p/cairn/{number}/1/builder/checks"),
        number,
    )
}

async fn checks_wake_rows(orch: &Orchestrator) -> Vec<(String, Option<String>, String)> {
    cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
        &orch.db.local,
        "job-checks",
    )
    .await
    .unwrap()
    .into_iter()
    .map(|sub| {
        (
            sub.source_kind,
            sub.source_ref,
            sub.state.as_str().to_string(),
        )
    })
    .collect()
}

async fn file_unrelated_run_request(
    orch: &Orchestrator,
) -> cairn_common::requests::OperatorRequest {
    use cairn_common::identity::PrincipalRef;
    use cairn_common::requests::{RequestContribution, RequestKind};
    use cairn_db::storage::requests::{file_request, NormalizedRequest};

    let origin = "cairn://p/cairn/999";
    let home = "cairn://p/cairn/999/1/builder";
    file_request(
        &orch.db.local,
        &NormalizedRequest {
            workspace_id: "default".into(),
            kind: RequestKind::FencedCommand,
            target: Some("command-canary".into()),
            target_identity: "watch-fixture".into(),
            coalescing_key: None,
            contribution: RequestContribution {
                id: String::new(),
                request_id: String::new(),
                origin_uri: origin.into(),
                run_id: "unrelated-filer".into(),
                principal: PrincipalRef::Agent {
                    node: home.into(),
                    run_id: Some("unrelated-filer".into()),
                },
                wake_destination: home.into(),
                owner_uri: origin.into(),
                answered_by_call: false,
                rationale: "rationale-canary".into(),
                waiting: vec![],
                requirements: Default::default(),
                minimum_target: None,
                normalized_target: serde_json::json!({}),
                active: true,
                satisfied_by_attempt: None,
                created_at: 1,
                withdrawal: None,
                filer_appearance: None,
            },
        },
        1,
    )
    .await
    .unwrap()
    .request
}

#[tokio::test]
async fn issue_watch_reports_an_already_resolved_status() {
    use serde_json::json;

    let orch = seeded_orch().await;
    let (target, _, subscriber_number) = seed_checks_node(&orch, false).await;
    let watched_number = subscriber_number + 1;
    orch.db
        .local
        .execute(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
             SELECT 'watched-issue',id,?1,'Watched issue','active',1,1 FROM projects WHERE key='cairn'",
            (i64::from(watched_number),),
        )
        .await
        .unwrap();
    let reference = format!("cairn://p/cairn/{watched_number}");
    for status in ["active", "merged", "closed", "done", "failed"] {
        orch.db
            .local
            .execute(
                "UPDATE issues SET status=?1 WHERE id='watched-issue'",
                (status.to_string(),),
            )
            .await
            .unwrap();

        for (fact_kinds, accepts_resolution) in [
            (None, true),
            (Some(json!(["resolved"])), true),
            (Some(json!(["review"])), false),
        ] {
            let mut filter = json!({"kind": "issue", "ref": reference});
            if let Some(fact_kinds) = fact_kinds {
                filter["factKinds"] = fact_kinds;
            }
            let item = change_item(
                &target,
                ChangeMode::Append,
                Some(json!({"subscribe": filter})),
            );
            let summary = apply(&orch, &item).await.unwrap();
            assert!(summary.contains(&reference), "{summary}");
            assert_eq!(
                summary.contains(&format!("already {status}; no need to wait")),
                accepts_resolution && status != "active",
                "{summary}"
            );
        }
    }
}

#[tokio::test]
async fn request_watch_preview_aliases_listing_and_cancellation_share_one_address() {
    use serde_json::json;

    let orch = seeded_orch().await;
    let (target, _, _) = seed_checks_node(&orch, false).await;
    let filed = file_unrelated_run_request(&orch).await;
    let alias = format!("cairn://requests/{}", filed.id);
    let subscribe = |filter| {
        change_item(
            &target,
            ChangeMode::Append,
            Some(json!({"subscribe": filter})),
        )
    };
    let cancel = change_item(
        &target,
        ChangeMode::Delete,
        Some(json!({"unsubscribe": {"kind": "requests", "ref": alias}})),
    );

    for invalid in [
        json!({"kind": "requests"}),
        json!({"kind": "requests", "ref": "cairn://requests"}),
        json!({"kind": "requests", "ref": "cairn://requests/99999"}),
        json!({"kind": "requests", "ref": "cairn://p/cairn/1"}),
        json!({"kind": "requests", "ref": format!("{}?format=json", filed.uri)}),
        json!({"kind": "requests", "ref": filed.uri, "on": null}),
        json!({"kind": "requests", "ref": filed.uri, "factKinds": []}),
    ] {
        let item = subscribe(invalid);
        assert!(preview(&orch, &item).await.is_err());
        assert!(apply(&orch, &item).await.is_err());
    }

    let numbered = subscribe(json!({"kind": "requests", "ref": filed.uri}));
    let legacy = subscribe(json!({"kind": "requests", "ref": alias}));
    assert!(preview(&orch, &legacy).await.unwrap().contains(&filed.uri));
    assert!(checks_wake_rows(&orch).await.is_empty());
    apply(&orch, &legacy).await.unwrap();
    apply(&orch, &numbered).await.unwrap();
    assert_eq!(
        checks_wake_rows(&orch).await,
        vec![("condition".into(), Some(filed.uri.clone()), "active".into())]
    );
    let read = crate::read::produce_cairn_resource(&orch, &request(), &target).await;
    assert!(!read.failed, "{}", read.content);
    assert!(read
        .content
        .contains(&format!("requests `{}` (one-shot)", filed.uri)));
    assert!(!read.content.contains("canary"));
    let other = subscribe(json!({
        "kind": "condition", "ref": filed.uri, "factKinds": ["unrelated_condition"]
    }));
    apply(&orch, &other).await.unwrap();
    assert!(preview(&orch, &cancel).await.unwrap().contains(&filed.uri));
    assert_eq!(checks_wake_rows(&orch).await.len(), 2);
    assert_eq!(
        apply(&orch, &cancel).await.unwrap(),
        "Unsubscribed 1 wake subscription(s)"
    );
    assert_eq!(
        apply(&orch, &cancel).await.unwrap(),
        "Unsubscribed 0 wake subscription(s)"
    );
    assert_eq!(
        checks_wake_rows(&orch).await,
        vec![("condition".into(), Some(filed.uri.clone()), "active".into())]
    );
}

async fn withdraw_unrelated_run_request(
    db: &cairn_db::storage::LocalDb,
    request: &cairn_common::requests::OperatorRequest,
    at: i64,
) {
    use cairn_common::requests::RequestWithdrawal;
    use cairn_core_base::run_context::AuthenticatedAgent;
    use cairn_db::storage::requests::{withdraw_selected_request, WithdrawalSelection};

    let requester = &request.requesters[0];
    let origin = requester.origin_uri.as_str();
    let agent = AuthenticatedAgent {
        home: requester.wake_destination.clone(),
        run_id: requester.run_id.clone(),
        job_id: "unrelated-filer-job".into(),
    };
    let (principal, appearance) = agent.appearance(at).unwrap();
    withdraw_selected_request(
        db,
        &request.id,
        WithdrawalSelection {
            origin: origin.into(),
            contribution_ids: request
                .requesters
                .iter()
                .filter(|c| c.active && c.request_id == request.id && c.origin_uri == origin)
                .map(|c| c.id.clone())
                .collect(),
            attribution: RequestWithdrawal::new(
                origin.into(),
                Some(agent.home),
                None,
                at,
                principal,
                appearance,
            )
            .unwrap(),
            parent: None,
            interrupted: None,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn request_watch_delivers_one_redacted_notice_before_or_after_settlement() {
    use cairn_core::operator_requests::drain_request_outbox;
    use cairn_core_base::storage::RowExt;
    use serde_json::json;

    for subscribe_first in [true, false] {
        let orch = seeded_orch().await;
        let (target, _, _) = seed_checks_node(&orch, false).await;
        let filed = file_unrelated_run_request(&orch).await;
        let subscribe = change_item(
            &target,
            ChangeMode::Append,
            Some(json!({"subscribe": {"kind": "requests", "ref": filed.uri}})),
        );
        if subscribe_first {
            apply(&orch, &subscribe).await.unwrap();
        }
        withdraw_unrelated_run_request(&orch.db.local, &filed, 2).await;
        if !subscribe_first {
            drain_request_outbox(&orch).await.unwrap();
            apply(&orch, &subscribe).await.unwrap();
        }
        drain_request_outbox(&orch).await.unwrap();
        assert!(
            checks_wake_rows(&orch).await.is_empty(),
            "one-shot consumed"
        );

        apply(&orch, &subscribe).await.unwrap();
        drain_request_outbox(&orch).await.unwrap();
        assert!(checks_wake_rows(&orch).await.is_empty(), "no replay watch");
        let messages = orch
            .db
            .local
            .query_all(
                "SELECT m.content FROM messages m JOIN message_recipients r ON r.message_id=m.id
                 WHERE r.recipient_job_id='job-checks'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            messages,
            vec![format!("Request settled: {} withdrawn", filed.uri)]
        );
    }
}

#[tokio::test]
async fn request_watch_follows_thread_session_rotation() {
    use cairn_core::operator_requests::drain_request_outbox;
    use cairn_core_base::storage::RowExt;
    use serde_json::json;

    let orch = seeded_orch().await;
    seed_checks_node(&orch, true).await;
    let add_session = |id: &'static str, at: i64| {
        orch.db.local.execute_script(format!(
            "INSERT INTO jobs(id, project_id, thread_id, status, uri_segment, node_name, created_at, updated_at)
             SELECT '{id}', project_id, id, 'idle', 'thread', 'thread', {at}, {at}
             FROM threads WHERE id='t-checks';"
        ))
    };
    add_session("session-a", 2).await.unwrap();
    let filed = file_unrelated_run_request(&orch).await;
    let target = "cairn://p/cairn/t/checks-home/wakes";
    let filter = json!({"kind": "requests", "ref": filed.uri});
    let subscribe = change_item(
        target,
        ChangeMode::Append,
        Some(json!({"subscribe": filter})),
    );
    apply(&orch, &subscribe).await.unwrap();

    orch.db
        .local
        .execute_script("UPDATE jobs SET status='complete' WHERE id='session-a';")
        .await
        .unwrap();
    add_session("session-b", 3).await.unwrap();
    apply(&orch, &subscribe).await.unwrap();
    let subscriptions = cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
        &orch.db.local,
        "session-b",
    )
    .await
    .unwrap();
    let pending: Vec<_> = subscriptions
        .iter()
        .filter(|sub| sub.source_ref.as_deref() == Some(filed.uri.as_str()))
        .collect();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].job_id, "session-a");

    withdraw_unrelated_run_request(&orch.db.local, &filed, 4).await;
    drain_request_outbox(&orch).await.unwrap();
    apply(&orch, &subscribe).await.unwrap();
    drain_request_outbox(&orch).await.unwrap();
    let messages = orch
        .db
        .local
        .query_all(
            "SELECT r.recipient_job_id, m.content FROM messages m
         JOIN message_recipients r ON r.message_id=m.id
         WHERE r.recipient_job_id IN ('session-a','session-b')",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        messages,
        vec![(
            "session-b".to_owned(),
            format!("Request settled: {} withdrawn", filed.uri)
        )]
    );
}

#[tokio::test]
async fn checks_unsubscribe_is_advertised_and_reaches_the_stored_row() {
    let orch = seeded_orch().await;
    let (target, checks_ref, _) = seed_checks_node(&orch, false).await;
    let watched = "cairn://p/cairn/999";

    let unsubscribe_checks = change_item(
        &target,
        ChangeMode::Delete,
        Some(serde_json::json!({"unsubscribe": {"kind": "checks"}})),
    );
    let before = checks_wake_rows(&orch).await;
    assert_eq!(
        apply(&orch, &unsubscribe_checks).await.unwrap(),
        "Unsubscribed 0 wake subscription(s)"
    );
    assert_eq!(
        checks_wake_rows(&orch).await,
        before,
        "no row, no tombstone: a checks watch has no derivation to refuse"
    );

    apply(
        &orch,
        &change_item(
            &target,
            ChangeMode::Append,
            Some(serde_json::json!({"mute": {"kind": "checks"}})),
        ),
    )
    .await
    .unwrap();
    apply(
        &orch,
        &change_item(
            &target,
            ChangeMode::Append,
            Some(serde_json::json!({"subscribe": {"kind": "issue", "ref": watched}})),
        ),
    )
    .await
    .unwrap();

    apply(
        &orch,
        &change_item(
            &target,
            ChangeMode::Delete,
            Some(serde_json::json!({"unsubscribe": {"kind": "issue", "ref": watched}})),
        ),
    )
    .await
    .unwrap();
    let rows = checks_wake_rows(&orch).await;
    assert!(
        rows.contains(&(
            "issue".to_string(),
            Some(watched.to_string()),
            "unsubscribed".to_string()
        )),
        "{rows:?}"
    );
    assert!(
        rows.contains(&(
            "condition".to_string(),
            Some(checks_ref.clone()),
            "muted".to_string()
        )),
        "unsubscribing an issue leaves the checks mute alone: {rows:?}"
    );

    apply(
        &orch,
        &change_item(
            &target,
            ChangeMode::Patch,
            Some(serde_json::json!({"unmute": {"kind": "checks"}})),
        ),
    )
    .await
    .unwrap();
    assert!(
        checks_wake_rows(&orch).await.contains(&(
            "condition".to_string(),
            Some(checks_ref.clone()),
            "active".to_string()
        )),
        "the checks alias still unmutes"
    );

    assert_eq!(
        apply(&orch, &unsubscribe_checks).await.unwrap(),
        "Unsubscribed 1 wake subscription(s)"
    );
    assert!(
        checks_wake_rows(&orch).await.contains(&(
            "condition".to_string(),
            Some(checks_ref),
            "unsubscribed".to_string()
        )),
        "the checks alias unsubscribes the stored row"
    );
}

#[tokio::test]
async fn condition_unsubscribe_by_checks_uri_on_a_thread_reaches_the_stored_row() {
    let orch = seeded_orch().await;
    let (target, checks_ref, _) = seed_checks_node(&orch, true).await;
    apply(
        &orch,
        &change_item(
            &target,
            ChangeMode::Append,
            Some(serde_json::json!({"mute": {"kind": "checks"}})),
        ),
    )
    .await
    .unwrap();

    let unsubscribe = change_item(
        &target,
        ChangeMode::Delete,
        Some(serde_json::json!({"unsubscribe": {"kind": "condition", "ref": checks_ref}})),
    );
    assert_eq!(
        apply(&orch, &unsubscribe).await.unwrap(),
        "Unsubscribed 1 wake subscription(s)"
    );
    assert_eq!(
        checks_wake_rows(&orch).await,
        vec![(
            "condition".to_string(),
            Some(checks_ref),
            "unsubscribed".to_string()
        )],
        "the row the mute stored is the row the unsubscribe reached"
    );
}

#[tokio::test]
async fn wake_previews_refuse_what_apply_refuses() {
    let orch = seeded_orch().await;
    let (target, _, _) = seed_checks_node(&orch, false).await;
    let before = checks_wake_rows(&orch).await;
    for filter in [
        serde_json::json!({"kind": "bogus"}),
        serde_json::json!({"kind": "user", "ref": "cairn://p/cairn/1"}),
        serde_json::json!({"kind": "issue"}),
    ] {
        for (mode, payload) in [
            (ChangeMode::Append, serde_json::json!({"subscribe": filter})),
            (ChangeMode::Append, serde_json::json!({"mute": filter})),
            (
                ChangeMode::Append,
                serde_json::json!({"mute": {"kind": "peer"}, "until": filter}),
            ),
            (ChangeMode::Patch, serde_json::json!({"unmute": filter})),
            (
                ChangeMode::Delete,
                serde_json::json!({"unsubscribe": filter}),
            ),
        ] {
            let item = change_item(&target, mode, Some(payload.clone()));
            let refused = apply(&orch, &item).await.unwrap_err();
            let previewed = preview(&orch, &item).await.unwrap_err();
            assert_eq!(
                previewed.error, refused.error,
                "preview and apply disagree on {payload}"
            );
            assert_eq!(
                checks_wake_rows(&orch).await,
                before,
                "refusing {payload} wrote a row"
            );
        }
    }
}

async fn seed_issue(orch: &Orchestrator) -> (String, i32) {
    let clock = RealClock;
    let repo_path = tempfile::tempdir()
        .unwrap()
        .keep()
        .to_string_lossy()
        .to_string();
    let project = project_crud::create_db(
        &orch.db.local,
        &clock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: None,
            name: "Cairn".to_string(),
            key: "cairn".to_string(),
            repo_path,
        },
    )
    .await
    .unwrap();
    let issue = issue_crud::create(
        &orch.db.local,
        &clock,
        CreateIssue {
            project_id: project.id.clone(),
            title: "Test issue".to_string(),
            description: Some("body".to_string()),
            backend_override: None,
            label_ids: None,
        },
        cairn_core_base::issues::authorship::installation_machine_authorship(
            "test-installation",
            1,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    (issue.id, issue.number)
}

pub(super) fn request() -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "change".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
    }
}

async fn seed_comment(
    orch: &Orchestrator,
    issue_id: &str,
    content: &str,
) -> cairn_core::models::Comment {
    comments::create(
        &orch.db.local,
        &RealClock,
        CreateComment {
            issue_id: issue_id.to_string(),
            content: content.to_string(),
            source: CommentSource::User,
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn creating_an_issue_with_an_unknown_label_creates_the_label() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;

    let item = change_item(
        "cairn://p/cairn/issues",
        ChangeMode::Append,
        Some(serde_json::json!({
            "title": "Labelled issue",
            "labels": ["execution-fabric"],
        })),
    );
    apply_as_run(&orch, &item, &run_id).await.unwrap();

    let vocabulary = cairn_core_base::labels::crud::list_labels(&orch.db.local)
        .await
        .unwrap();
    assert_eq!(
        vocabulary.iter().map(|l| l.id.as_str()).collect::<Vec<_>>(),
        vec!["execution-fabric"]
    );

    let rendered = crate::issue::read_issue_with_sections(
        &orch.db.local,
        &orch.db.local,
        &orch.db.all_dbs().await,
        "cairn",
        2,
        String::new(),
    )
    .await
    .unwrap();
    assert!(rendered.contains("execution-fabric"), "in: {rendered}");
}

#[tokio::test]
async fn patching_an_issue_with_an_unknown_label_creates_the_label() {
    let orch = seeded_orch().await;
    let (_issue_id, number) = seed_issue(&orch).await;

    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"labels": ["Execution Fabric", "urgent"]})),
    );
    apply(&orch, &item).await.unwrap();

    let vocabulary = cairn_core_base::labels::crud::list_labels(&orch.db.local)
        .await
        .unwrap();
    assert_eq!(
        vocabulary.iter().map(|l| l.id.as_str()).collect::<Vec<_>>(),
        vec!["execution-fabric", "urgent"]
    );

    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"labels": ["execution-fabric"]})),
    );
    apply(&orch, &item).await.unwrap();
    assert_eq!(
        cairn_core_base::labels::crud::list_labels(&orch.db.local)
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn patching_labels_whose_names_share_a_long_slug_prefix_attaches_each() {
    let orch = seeded_orch().await;
    let (_issue_id, number) = seed_issue(&orch).await;
    let prefix = "incident:test-failure:cairn_core::orchestrator::real_store_collision_tests::";
    let names = [
        format!("{prefix}first_test"),
        format!("{prefix}second_test"),
    ];

    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"labels": names})),
    );
    apply(&orch, &item).await.unwrap();

    let vocabulary = cairn_core_base::labels::crud::list_labels(&orch.db.local)
        .await
        .unwrap();
    let mut vocabulary_names = vocabulary
        .iter()
        .map(|label| label.name.clone())
        .collect::<Vec<_>>();
    vocabulary_names.sort();
    assert_eq!(vocabulary_names, names.to_vec());

    let rendered = crate::issue::read_issue_with_sections(
        &orch.db.local,
        &orch.db.local,
        &orch.db.all_dbs().await,
        "cairn",
        number,
        String::new(),
    )
    .await
    .unwrap();
    for name in &names {
        assert!(rendered.contains(name.as_str()), "{name} in: {rendered}");
    }
}

#[tokio::test]
async fn comments_get_sequential_per_issue_seqs() {
    let orch = seeded_orch().await;
    let (issue_id, _number) = seed_issue(&orch).await;
    let c1 = seed_comment(&orch, &issue_id, "first").await;
    let c2 = seed_comment(&orch, &issue_id, "second").await;
    let c3 = seed_comment(&orch, &issue_id, "third").await;
    assert_eq!((c1.seq, c2.seq, c3.seq), (1, 2, 3));
}

#[tokio::test]
async fn read_collection_lists_comments_with_seq_source_and_content() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let c1 = seed_comment(&orch, &issue_id, "first comment").await;
    let _c2 = seed_comment(&orch, &issue_id, "second comment").await;
    let rendered = crate::issue::read_issue_comments(&orch.db.local, "cairn", number)
        .await
        .unwrap();
    assert!(rendered.contains("first comment"));
    assert!(rendered.contains("second comment"));
    assert!(!rendered.contains(&c1.id), "uuid leaked into: {rendered}");
}

#[tokio::test]
async fn edit_comment_by_seq_updates_only_that_comment() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let c1 = seed_comment(&orch, &issue_id, "first").await;
    let c2 = seed_comment(&orch, &issue_id, "second").await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}/comments/{}", c1.seq),
        ChangeMode::Patch,
        Some(serde_json::json!({"content": "edited"})),
    );
    apply(&orch, &item).await.unwrap();
    let listed = comments::list(&orch.db.local, &issue_id).await.unwrap();
    assert_eq!(
        listed.iter().find(|c| c.id == c1.id).unwrap().content,
        "edited"
    );
    assert_eq!(
        listed.iter().find(|c| c.id == c2.id).unwrap().content,
        "second"
    );
}

#[tokio::test]
async fn delete_comment_by_seq_removes_only_that_comment() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let c1 = seed_comment(&orch, &issue_id, "first").await;
    let c2 = seed_comment(&orch, &issue_id, "second").await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}/comments/{}", c1.seq),
        ChangeMode::Delete,
        None,
    );
    apply(&orch, &item).await.unwrap();
    let listed = comments::list(&orch.db.local, &issue_id).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, c2.id);
}

#[tokio::test]
async fn edit_missing_comment_seq_is_clean_not_found() {
    let orch = seeded_orch().await;
    let (_issue_id, number) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}/comments/999"),
        ChangeMode::Patch,
        Some(serde_json::json!({"content": "edited"})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn delete_missing_comment_seq_is_clean_not_found() {
    let orch = seeded_orch().await;
    let (_issue_id, number) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}/comments/999"),
        ChangeMode::Delete,
        None,
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn issue_uri_append_still_creates_a_comment() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Append,
        Some(serde_json::json!({"content": "a fresh comment"})),
    );
    apply(&orch, &item).await.unwrap();
    let listed = comments::list(&orch.db.local, &issue_id).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].content, "a fresh comment");
}

#[tokio::test]
async fn the_packs_resource_refuses_to_install_a_machine_service() {
    let orch = seeded_orch().await;
    let resources = tempfile::tempdir().unwrap().keep();
    let kit = resources.join("packs/kit");
    std::fs::create_dir_all(kit.join("services/probe")).unwrap();
    std::fs::write(
        kit.join("cairn-pack.yaml"),
        "id: kit\nname: Kit\nversion: 1.0.0\n",
    )
    .unwrap();
    std::fs::write(
        kit.join("services/probe/service.yaml"),
        "name: Probe\nruntime: native\nplacement: per-machine\n",
    )
    .unwrap();
    cairn_core::config::pack::record_source_dir(
        &cairn_core_base::services::RealFileSystem,
        &resources,
        &orch.config_dir,
    )
    .unwrap();

    apply(
        &orch,
        &change_item(
            "cairn://packs/kit",
            ChangeMode::Patch,
            Some(serde_json::json!({"action": "install"})),
        ),
    )
    .await
    .unwrap_err();
    assert!(cairn_core::config::pack::lock::read_lock(&orch.config_dir, "kit").is_none());
    assert!(!orch.config_dir.join("services/probe").exists());
}

pub(super) fn change_item(
    target: &str,
    mode: ChangeMode,
    payload: Option<serde_json::Value>,
) -> ChangeItem {
    ChangeItem {
        target: target.to_string(),
        mode,
        payload,
    }
}

pub(super) async fn apply(
    orch: &Orchestrator,
    item: &ChangeItem,
) -> ResourceMutationResult<String> {
    dispatch_resource_change(orch, &request(), 0, item, false)
        .await
        .map(|change| change.summary)
}

pub(super) async fn apply_as_run(
    orch: &Orchestrator,
    item: &ChangeItem,
    run_id: &str,
) -> ResourceMutationResult<String> {
    let req = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some(run_id.to_string()),
        tool: "change".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    dispatch_resource_change(orch, &req, 0, item, false)
        .await
        .map(|change| change.summary)
}

pub(super) async fn add_issue(orch: &Orchestrator, project_id: &str, title: &str) -> (String, i32) {
    let issue = issue_crud::create(
        &orch.db.local,
        &RealClock,
        CreateIssue {
            project_id: project_id.to_string(),
            title: title.to_string(),
            description: None,
            backend_override: None,
            label_ids: None,
        },
        cairn_core_base::issues::authorship::installation_machine_authorship(
            "test-installation",
            1,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    (issue.id, issue.number)
}

async fn project_id_of(orch: &Orchestrator, issue_id: &str) -> String {
    issue_crud::get(&orch.db.local, issue_id)
        .await
        .unwrap()
        .unwrap()
        .project_id
}

async fn parent_issue_id_of(orch: &Orchestrator, issue_id: &str) -> Option<String> {
    issue_crud::get(&orch.db.local, issue_id)
        .await
        .unwrap()
        .unwrap()
        .parent_issue_id
}

pub(super) async fn parent_thread_id_of(orch: &Orchestrator, issue_id: &str) -> Option<String> {
    issue_crud::get(&orch.db.local, issue_id)
        .await
        .unwrap()
        .unwrap()
        .parent_thread_id
}

async fn add_thread(
    orch: &Orchestrator,
    project_id: &str,
    name: &str,
    migrated_from: Option<i32>,
) -> String {
    let id = format!("t-{name}");
    exec_sql(
        orch,
        format!(
            "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at) \
             VALUES ('{id}', '{project_id}', '{name}', 'active', 'none', 1, 1)"
        ),
    )
    .await;
    if let Some(number) = migrated_from {
        exec_sql(
            orch,
            format!(
                "INSERT INTO thread_address_aliases (project_id, name, thread_id, kind, created_at) \
                 VALUES ('{project_id}', '{number}', '{id}', 'migrated_number', 1)"
            ),
        )
        .await;
    }
    id
}

async fn parent_job_id_of(orch: &Orchestrator, issue_id: &str) -> Option<String> {
    orch.db
        .local
        .query_all(
            "SELECT parent_job_id FROM issues WHERE id = ?1",
            (issue_id.to_string(),),
            |row| cairn_core_base::storage::RowExt::opt_text(row, 0),
        )
        .await
        .unwrap()
        .pop()
        .flatten()
}

pub(super) async fn seed_thread_session_run(
    orch: &Orchestrator,
    project_id: &str,
    name: &str,
) -> (String, String, String) {
    let thread_id = add_thread(orch, project_id, name, None).await;
    let session = cairn_core::threads::ensure_thread_session(&orch.db.local, &thread_id)
        .await
        .unwrap();
    let run_id = format!("run-{name}");
    exec_sql(
        orch,
        format!(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) \
             VALUES ('{run_id}', '{project_id}', '{session}', 'live', 1, 1)"
        ),
    )
    .await;
    (thread_id, session, run_id)
}

async fn create_issue_as_run(
    orch: &Orchestrator,
    run_id: &str,
    title: &str,
    parent: Option<&str>,
) -> (String, i32) {
    let mut payload = serde_json::json!({"title": title});
    if let Some(parent) = parent {
        payload["parent"] = serde_json::json!(parent);
    }
    apply_as_run(
        orch,
        &change_item("cairn://p/cairn/issues", ChangeMode::Append, Some(payload)),
        run_id,
    )
    .await
    .unwrap();
    let mut found = orch
        .db
        .local
        .query_all(
            "SELECT id, number FROM issues WHERE title = ?1",
            (title.to_string(),),
            |row| {
                Ok((
                    cairn_core_base::storage::RowExt::text(row, 0)?,
                    cairn_core_base::storage::RowExt::opt_i64(row, 1)?.unwrap_or_default() as i32,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(found.len(), 1, "expected exactly one issue titled {title}");
    found.pop().unwrap()
}

async fn parent_branch_of(orch: &Orchestrator, issue_id: &str) -> Option<String> {
    let issue_id = issue_id.to_string();
    orch.db
        .local
        .read(move |conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                cairn_core::issues::relations::resolve_parent_branch(conn, &issue_id).await
            })
        })
        .await
        .unwrap()
}

pub(super) async fn exec_sql(orch: &Orchestrator, sql: String) {
    orch.db
        .local
        .write(move |conn| {
            let sql = sql.clone();
            Box::pin(async move {
                conn.execute(&sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

async fn run_status_for(orch: &Orchestrator, run_id: &str) -> Option<String> {
    let run_id = run_id.to_string();
    orch.db
        .local
        .read(move |conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT status FROM runs WHERE id = ?1", (run_id.as_str(),))
                    .await?;
                cairn_core_base::storage::next_opt_text(&mut rows, 0).await
            })
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn repl_and_placement_default_writes_read_a_named_string_as_its_object() {
    let orch = seeded_orch().await;
    let _link = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    let (number, _job, run_id) = seed_running_node(&orch).await;
    exec_sql(
        &orch,
        "INSERT INTO jobs(id, parent_job_id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment) \
         SELECT 'job-sub', id, execution_id, issue_id, project_id, 'Explore', 'running', 2, 2, 'sub' FROM jobs WHERE id = 'job-stop'"
            .to_string(),
    )
    .await;
    exec_sql(
        &orch,
        r#"UPDATE executions SET snapshot = json_set(snapshot, '$.agents.builder', json('{"id":"builder","name":"Builder","description":"","prompt":"","fence":"ask"}')) WHERE id = 'exec-stop'"#.to_string(),
    )
    .await;
    exec_sql(
        &orch,
        "UPDATE jobs SET agent_config_id = 'builder' WHERE id = 'job-stop'".to_string(),
    )
    .await;
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some(run_id),
        tool: "change".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let node = format!("cairn://p/cairn/{number}/1/builder");
    for (target, mode, base) in [
        (
            format!("{node}/repl/probe"),
            ChangeMode::Create,
            serde_json::json!({ "interpreter": "python" }),
        ),
        (node.clone(), ChangeMode::Patch, serde_json::json!({})),
        (
            format!("{node}/task/sub"),
            ChangeMode::Patch,
            serde_json::json!({}),
        ),
    ] {
        let preview = |executor: serde_json::Value| {
            let mut payload = base.clone();
            payload["executor"] = executor;
            change_item(&target, mode, Some(payload))
        };
        let mut summaries = Vec::new();
        for executor in [
            serde_json::json!("linux"),
            serde_json::json!({ "os": "linux" }),
        ] {
            summaries.push(
                dispatch_resource_change(&orch, &request, 0, &preview(executor), true)
                    .await
                    .unwrap_or_else(|failure| panic!("{target}: {}", failure.error))
                    .summary,
            );
        }
        let [string, object] = summaries.as_slice() else {
            unreachable!()
        };
        assert!(!object.contains("Adjusted:"), "{target}: {object}");
        assert_eq!(string.matches("Adjusted:").count(), 1, "{target}: {string}");
        assert!(
            string.contains("\"linux\" \u{2192} {\"os\":\"linux\"}"),
            "{target}: {string}"
        );
        if mode == ChangeMode::Patch {
            for executor in [
                serde_json::json!("exec-a"),
                serde_json::json!({ "name": "exec-a" }),
            ] {
                let refused =
                    dispatch_resource_change(&orch, &request, 0, &preview(executor), true)
                        .await
                        .unwrap_err();
                assert!(
                    refused.error.contains("never names a machine"),
                    "{target}: {}",
                    refused.error
                );
            }
        }
        assert_eq!(string.lines().next(), object.lines().next(), "{target}");
        let refused = dispatch_resource_change(
            &orch,
            &request,
            0,
            &preview(serde_json::json!("nowhere")),
            true,
        )
        .await
        .unwrap_err();
        assert!(
            refused.error.contains("`payload.executor` \"nowhere\""),
            "{target}: {}",
            refused.error
        );
    }

    use cairn_fleet::placement_default::{load, DefaultOwner};
    for (target, job) in [
        (node.clone(), "job-stop"),
        (format!("{node}/task/sub"), "job-sub"),
    ] {
        let mut stored = Vec::new();
        for executor in [
            serde_json::json!("linux"),
            serde_json::json!({ "os": "linux" }),
        ] {
            let applied = dispatch_resource_change(
                &orch,
                &request,
                0,
                &change_item(
                    &target,
                    ChangeMode::Patch,
                    Some(serde_json::json!({ "executor": executor.clone() })),
                ),
                false,
            )
            .await
            .unwrap_or_else(|failure| panic!("{target}: {}", failure.error))
            .summary;
            assert_eq!(
                applied.matches("Adjusted:").count(),
                usize::from(executor.is_string()),
                "{target}: {applied}"
            );
            let default = load(&orch.db.local, &DefaultOwner::Job(job.into()))
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{target} stored no default"));
            stored.push(default.selector);
            dispatch_resource_change(
                &orch,
                &request,
                0,
                &change_item(
                    &target,
                    ChangeMode::Patch,
                    Some(serde_json::json!({ "executor": null })),
                ),
                false,
            )
            .await
            .unwrap();
        }
        assert_eq!(stored[0], stored[1], "{target}");
        assert_eq!(stored[0].os.as_deref(), Some("linux"), "{target}");
    }

    exec_sql(
        &orch,
        r#"UPDATE executions SET snapshot = json_set(snapshot, '$.agents.builder', json('{"id":"builder","name":"Builder","description":"","prompt":"","tools":[],"disallowedTools":null,"skills":null,"fence":"ask"}')) WHERE id = 'exec-stop'"#.to_string(),
    )
    .await;
    exec_sql(
        &orch,
        "UPDATE jobs SET agent_config_id = 'builder' WHERE id = 'job-stop'".to_string(),
    )
    .await;
    let mut refusals = Vec::new();
    for executor in [
        serde_json::json!("windows"),
        serde_json::json!({ "os": "windows" }),
    ] {
        let create = change_item(
            &format!("{node}/repl/probe"),
            ChangeMode::Create,
            Some(serde_json::json!({ "interpreter": "python", "executor": executor })),
        );
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            dispatch_resource_change(&orch, &request, 0, &create, false),
        )
        .await
        .expect("resident placement answers a platform no machine has");
        refusals.push(
            outcome
                .err()
                .unwrap_or_else(|| panic!("a windows REPL was placed here"))
                .error,
        );
    }
    assert_eq!(refusals[0], refusals[1]);
    assert!(
        refusals[0].contains("does not resolve to a committed head"),
        "{}",
        refusals[0]
    );
}

pub(super) async fn seed_running_node(orch: &Orchestrator) -> (i32, String, String) {
    let (issue_id, number) = seed_issue(orch).await;
    let issue_id_for_lookup = issue_id.clone();
    let project_id = orch
        .db
        .local
        .read(move |conn| {
            let issue_id = issue_id_for_lookup.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT project_id FROM issues WHERE id = ?1",
                        (issue_id.as_str(),),
                    )
                    .await?;
                cairn_core_base::storage::next_opt_text(&mut rows, 0).await
            })
        })
        .await
        .unwrap()
        .unwrap();

    let snapshot = crate::test_support::shipping_execution_snapshot_json(&issue_id, &project_id);
    exec_sql(
        orch,
        format!(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) \
                 VALUES ('exec-stop', 'recipe', '{issue_id}', '{project_id}', 'running', 1, 1, '{snapshot}')"
        ),
    )
    .await;
    exec_sql(
            orch,
            format!(
                "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch) \
                 VALUES ('job-stop', 'exec-stop', 'builder', '{issue_id}', '{project_id}', 'Builder', 'running', 1, 1, 'builder', 'agent/builder')"
            ),
        )
        .await;
    exec_sql(
        orch,
        format!(
            "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at) \
                 VALUES ('run-stop', '{issue_id}', '{project_id}', 'job-stop', 'live', 1, 1)"
        ),
    )
    .await;

    (number, "job-stop".to_string(), "run-stop".to_string())
}

#[tokio::test]
async fn node_patch_stop_interrupts_live_run() {
    let orch = seeded_orch().await;
    let (number, _job_id, run_id) = seed_running_node(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}/1/builder"),
        ChangeMode::Patch,
        Some(serde_json::json!({"action": "stop"})),
    );
    apply(&orch, &item).await.unwrap();
    let status = run_status_for(&orch, &run_id).await;
    assert_ne!(
        status.as_deref(),
        Some("live"),
        "run should no longer be live"
    );
}

async fn seed_live_session(orch: &Orchestrator, job_id: &str, run_id: &str) {
    exec_sql(
        orch,
        format!(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at, account_id) \
             VALUES ('sess-stop', '{job_id}', 'claude', 'open', 1, 1, 1, 'acc-1')"
        ),
    )
    .await;
    exec_sql(
        orch,
        format!("UPDATE runs SET session_id = 'sess-stop', started_at = 5 WHERE id = '{run_id}'"),
    )
    .await;
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("sess-stop"),
        Some(job_id),
    );
    handle.facts = Some(cairn_models::interface::session::SessionFacts {
        provider: "claude".to_string(),
        backend_session_id: Some("sess-stop".to_string()),
        account_id: Some("acc-1".to_string()),
        host: "local".to_string(),
        model: None,
    });
    orch.process_state
        .register_process(run_id.to_string(), handle)
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_node_is_a_session_seen_through_the_models_facet() {
    use cairn_models::interface::{Models, SessionState};
    let orch = seeded_orch().await;
    let (number, job_id, run_id) = seed_running_node(&orch).await;
    seed_live_session(&orch, &job_id, &run_id).await;
    let sessions = orch.sessions();
    assert_eq!(sessions.len(), 1);
    let session = &sessions[0];
    assert_eq!(session.session_id.as_deref(), Some("sess-stop"));
    assert_eq!(session.run_id, run_id);
    assert_eq!(session.provider, "claude");
    assert_eq!(session.account_id.as_deref(), Some("acc-1"));
    assert_eq!(session.backend_session_id.as_deref(), Some("sess-stop"));
    assert_eq!(session.started_at, Some(5));
    assert_eq!(session.host, "local");
    assert_eq!(session.state, SessionState::Busy);
    let node = session.node_uri.as_deref().expect("resolves to its node");
    assert!(node.ends_with(&format!("/{number}/1/builder")), "{node}");
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_a_session_is_stopping_its_node() {
    async fn stopped(
        target: impl Fn(i32) -> String,
    ) -> (String, Option<String>, Option<String>, bool) {
        let orch = seeded_orch().await;
        let (number, job_id, run_id) = seed_running_node(&orch).await;
        seed_live_session(&orch, &job_id, &run_id).await;
        let item = change_item(
            &target(number),
            ChangeMode::Patch,
            Some(serde_json::json!({"action": "stop"})),
        );
        let summary = apply(&orch, &item).await.unwrap();
        let job_status = orch
            .db
            .local
            .read(move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                        .await?;
                    cairn_core_base::storage::next_opt_text(&mut rows, 0).await
                })
            })
            .await
            .unwrap();
        (
            summary,
            run_status_for(&orch, &run_id).await,
            job_status,
            orch.process_state.has_process(&run_id).is_some(),
        )
    }

    let (_, node_run, node_job, node_attached) =
        stopped(|number| format!("cairn://p/cairn/{number}/1/builder")).await;
    let (_, session_run, session_job, session_attached) =
        stopped(|_| "cairn://models/sessions/sess-stop".to_string()).await;

    assert_eq!(session_run, node_run);
    assert_eq!(session_job, node_job);
    assert_eq!(session_attached, node_attached);
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_an_unknown_session_points_at_the_live_list() {
    let orch = seeded_orch().await;
    let item = change_item(
        "cairn://models/sessions/nope",
        ChangeMode::Patch,
        Some(serde_json::json!({"action": "stop"})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn node_patch_merge_without_pr_still_errors() {
    let orch = seeded_orch().await;
    let (number, _job_id, _run_id) = seed_running_node(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}/1/builder"),
        ChangeMode::Patch,
        Some(serde_json::json!({"action": "merge"})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn node_patch_stop_dry_run_describes_without_stopping() {
    let orch = seeded_orch().await;
    let (number, _job_id, run_id) = seed_running_node(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}/1/builder"),
        ChangeMode::Patch,
        Some(serde_json::json!({"action": "stop"})),
    );
    dispatch_resource_change(&orch, &request(), 0, &item, true)
        .await
        .unwrap();
    assert_eq!(
        run_status_for(&orch, &run_id).await.as_deref(),
        Some("live")
    );
}

#[tokio::test]
async fn patch_status_closed_resolves_issue() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"status": "closed"})),
    );
    let summary = apply(&orch, &item).await.unwrap();
    assert_eq!(
        summary,
        format!("Patched issue cairn/{number} (status=closed)")
    );
    let issue = issue_crud::get(&orch.db.local, &issue_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(issue.status, IssueStatus::Closed);
    assert!(issue.closed_at.is_some());
}

#[tokio::test]
async fn patch_status_merged_resolves_issue() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"status": "merged"})),
    );
    apply(&orch, &item).await.unwrap();
    let issue = issue_crud::get(&orch.db.local, &issue_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(issue.status, IssueStatus::Merged);
    assert!(issue.merged_at.is_some());
}

async fn issue_by_number(orch: &Orchestrator, number: i32) -> cairn_core::models::Issue {
    let id = orch
        .db
        .local
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT id FROM issues WHERE number = ?1", (number,))
                    .await?;
                cairn_core_base::storage::next_opt_text(&mut rows, 0).await
            })
        })
        .await
        .unwrap()
        .unwrap();
    issue_crud::get(&orch.db.local, &id).await.unwrap().unwrap()
}

async fn seed_running_and_queued(orch: &Orchestrator) -> (i32, String) {
    let (number, _job_id, run_id) = seed_running_node(orch).await;
    exec_sql(
        orch,
        "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment) \
         SELECT 'job-queued', 'exec-stop', 'reviewer', issue_id, project_id, 'Reviewer', 'pending', 2, 2, 'reviewer' \
         FROM jobs WHERE id = 'job-stop'"
            .to_string(),
    )
    .await;
    (number, run_id)
}

async fn job_status_for(orch: &Orchestrator, job_id: &'static str) -> Option<String> {
    orch.db
        .local
        .query_opt_text("SELECT status FROM jobs WHERE id = ?1", (job_id,))
        .await
        .unwrap()
}

#[tokio::test]
async fn patch_status_closed_with_live_work_resolves_and_reports_it() {
    let orch = seeded_orch().await;
    let (number, run_id) = seed_running_and_queued(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"status": "closed"})),
    );

    let summary = apply(&orch, &item).await.unwrap();

    assert!(
        summary.starts_with(&format!("Patched issue cairn/{number} (status=closed)")),
        "{summary}"
    );
    assert!(
        summary.contains("Stopped: Builder (running now)."),
        "names the running work it stopped: {summary}"
    );
    assert!(
        summary.contains("Cancelled: Reviewer (queued, never started)."),
        "names the queued work it cancelled: {summary}"
    );
    assert!(
        summary.contains("`agent/builder`"),
        "names the branch handed to teardown: {summary}"
    );
    assert!(!summary.contains("confirm"), "{summary}");

    assert_eq!(
        issue_by_number(&orch, number).await.status,
        IssueStatus::Closed
    );
    assert_ne!(
        run_status_for(&orch, &run_id).await.as_deref(),
        Some("live"),
        "the close stops the run"
    );
    assert_eq!(
        job_status_for(&orch, "job-queued").await.as_deref(),
        Some("cancelled")
    );
}

#[tokio::test]
async fn a_payload_still_carrying_confirm_behaves_as_one_without_it() {
    for confirm in [serde_json::json!(true), serde_json::json!(false)] {
        let orch = seeded_orch().await;
        let (number, run_id) = seed_running_and_queued(&orch).await;
        let item = change_item(
            &format!("cairn://p/cairn/{number}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"status": "closed", "confirm": confirm})),
        );

        let summary = apply(&orch, &item).await.unwrap();

        assert!(
            summary.contains("Stopped: Builder (running now).")
                && summary.contains("Cancelled: Reviewer (queued, never started)."),
            "{summary}"
        );
        assert!(
            summary.ends_with(CONFIRM_IGNORED),
            "says the key was ignored: {summary}"
        );
        assert_eq!(
            issue_by_number(&orch, number).await.status,
            IssueStatus::Closed
        );
        assert_ne!(
            run_status_for(&orch, &run_id).await.as_deref(),
            Some("live")
        );
    }

    let orch = seeded_orch().await;
    let (_issue_id, number) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"title": "Renamed", "confirm": true})),
    );
    assert_eq!(
        apply(&orch, &item).await.unwrap(),
        format!("Patched issue cairn/{number}\n{CONFIRM_IGNORED}")
    );
    assert_eq!(issue_by_number(&orch, number).await.title, "Renamed");

    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"title": "Renamed again"})),
    );
    let summary = apply(&orch, &item).await.unwrap();
    assert!(!summary.contains("confirm"), "{summary}");
}

const CONFIRM_IGNORED: &str = "`confirm` is no longer needed: a resolution stops live work on the first call. It was ignored.";

#[tokio::test]
async fn a_refused_resolution_leaves_the_rest_of_the_patch_unapplied() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, merge_method, opened_at, updated_at) \
             SELECT 'mr-open', 'job-x', project_id, id, 'PR', 'feature', 'main', 'open', 'squash', 1, 1 FROM issues WHERE id = '{issue_id}'"
        ),
    )
    .await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"title": "Renamed", "status": "merged"})),
    );

    let err = apply(&orch, &item).await.unwrap_err();

    assert!(err.error.contains("OPEN pull request"), "{}", err.error);
    let issue = issue_by_number(&orch, number).await;
    assert_eq!(
        issue.title, "Test issue",
        "a refused write applies none of its fields"
    );
    assert_eq!(issue.status, IssueStatus::Backlog);
}

#[tokio::test]
async fn patch_invalid_status_is_rejected() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    for bad in ["backlog", "active", "frobnicate"] {
        let item = change_item(
            &format!("cairn://p/cairn/{number}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"title": "Renamed", "status": bad})),
        );
        apply(&orch, &item).await.unwrap_err();
        assert_eq!(
            issue_by_number(&orch, number).await.title,
            "Test issue",
            "a refused status must not apply the rest of the patch"
        );
    }
    let issue = issue_crud::get(&orch.db.local, &issue_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(issue.status, IssueStatus::Backlog);
}

#[tokio::test]
async fn patch_title_and_in_place_edits_leave_status_untouched() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let uri = format!("cairn://p/cairn/{number}");
    let patch = |payload: serde_json::Value| change_item(&uri, ChangeMode::Patch, Some(payload));
    let stored = || async {
        issue_crud::get(&orch.db.local, &issue_id)
            .await
            .unwrap()
            .unwrap()
    };
    apply(&orch, &patch(serde_json::json!({"title": "Renamed"})))
        .await
        .unwrap();
    let issue = stored().await;
    assert_eq!(issue.title, "Renamed");
    assert_eq!(issue.status, IssueStatus::Backlog);

    apply(
        &orch,
        &patch(serde_json::json!({
            "field": "title", "old_string": "Renamed", "new_string": "Retitled",
            "description": "one\ntwo\nthree\ntwo",
        })),
    )
    .await
    .unwrap();
    apply(
        &orch,
        &patch(serde_json::json!({"old_string": "three", "new_string": "3"})),
    )
    .await
    .unwrap();
    let issue = stored().await;
    assert_eq!(issue.title, "Retitled");
    assert_eq!(issue.description, "one\ntwo\n3\ntwo");

    for (payload, says) in [
        (
            serde_json::json!({"old_string": "absent", "new_string": "x"}),
            "old_string not found",
        ),
        (
            serde_json::json!({"old_string": "two", "new_string": "2"}),
            "old_string matched 2 times; use replace_all:true",
        ),
        (
            serde_json::json!({"description": "x", "old_string": "one", "new_string": "1"}),
            "payload.description cannot be combined with old_string/new_string",
        ),
    ] {
        let item = patch(payload);
        let refusal = preview(&orch, &item).await.unwrap_err().error;
        assert!(refusal.contains(says), "preview: {refusal}");
        let refusal = apply(&orch, &item).await.unwrap_err().error;
        assert!(refusal.contains(says), "apply: {refusal}");
    }
    apply(
        &orch,
        &patch(serde_json::json!({"old_string": "two", "new_string": "2", "replace_all": true})),
    )
    .await
    .unwrap();
    let issue = stored().await;
    assert_eq!(issue.description, "one\n2\n3\n2");
    assert_eq!(issue.status, IssueStatus::Backlog);
}

#[tokio::test]
async fn patch_in_place_edit_without_field_falls_back_to_the_title() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let uri = format!("cairn://p/cairn/{number}");
    let patch = |payload: serde_json::Value| change_item(&uri, ChangeMode::Patch, Some(payload));
    let stored = || async {
        issue_crud::get(&orch.db.local, &issue_id)
            .await
            .unwrap()
            .unwrap()
    };
    apply(
        &orch,
        &patch(serde_json::json!({"title": "Shared title", "description": "Shared body"})),
    )
    .await
    .unwrap();

    let reply = apply(
        &orch,
        &patch(serde_json::json!({"old_string": "Shared", "new_string": "Own"})),
    )
    .await
    .unwrap();
    assert!(!reply.contains("Adjusted:"), "{reply}");
    let issue = stored().await;
    assert_eq!(issue.title, "Shared title");
    assert_eq!(issue.description, "Own body");

    let item = patch(serde_json::json!({"old_string": "Shared", "new_string": "Renamed"}));
    let adjusted = "Adjusted: `payload.field` absent (`description` by default) \u{2192} `title` (the only field containing old_string).";
    let previewed = preview(&orch, &item).await.unwrap();
    assert!(previewed.contains("title edited in place"), "{previewed}");
    assert!(previewed.contains(adjusted), "{previewed}");
    let reply = apply(&orch, &item).await.unwrap();
    assert!(reply.contains(adjusted), "{reply}");
    let issue = stored().await;
    assert_eq!(issue.title, "Renamed title");
    assert_eq!(issue.description, "Own body");

    let refusal = apply(
        &orch,
        &patch(serde_json::json!({"old_string": "absent", "new_string": "x"})),
    )
    .await
    .unwrap_err()
    .error;
    assert!(
        refusal.contains(
            "Searched every text field of this issue: description, title; old_string matched in none of them."
        ),
        "{refusal}"
    );

    let refusal = apply(
        &orch,
        &patch(serde_json::json!({"title": "T", "old_string": "Renamed", "new_string": "x"})),
    )
    .await
    .unwrap_err()
    .error;
    assert!(refusal.contains("old_string not found"), "{refusal}");
    let issue = stored().await;
    assert_eq!(issue.title, "Renamed title");
    assert_eq!(issue.description, "Own body");
}

#[tokio::test]
async fn patch_parent_hands_child_attention_to_the_parents_coordinator() {
    let orch = seeded_orch().await;
    let (number, job_id, run_id) = seed_running_node(&orch).await;
    let running_issue =
        cairn_core::issues::relations::issue_id_for_project_number(&orch.db.local, "cairn", number)
            .await
            .unwrap()
            .unwrap();
    let project_id = project_id_of(&orch, &running_issue).await;
    let (parent_id, parent_num) = add_issue(&orch, &project_id, "Parent").await;
    let (child_id, child_num) = add_issue(&orch, &project_id, "Child").await;
    let item = change_item(
        &format!("cairn://p/cairn/{child_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": format!("cairn://p/cairn/{parent_num}")})),
    );
    apply_as_run(&orch, &item, &run_id).await.unwrap();
    assert_eq!(
        parent_issue_id_of(&orch, &child_id).await.as_deref(),
        Some(parent_id.as_str())
    );

    assert!(
        cairn_core::internal::orchestrator::wakes::issue_watchers(
            &orch.db.local,
            &format!("cairn://p/cairn/{child_num}")
        )
        .await
        .unwrap()
        .is_empty(),
        "adoption alone does not name a coordinator; the parent issue must have one"
    );

    exec_sql(
        &orch,
        format!(
            "UPDATE jobs SET issue_id = '{parent_id}', current_session_id = 'sess' \
             WHERE id = '{job_id}'"
        ),
    )
    .await;
    assert_eq!(
        cairn_core::internal::orchestrator::wakes::issue_watchers(
            &orch.db.local,
            &format!("cairn://p/cairn/{child_num}")
        )
        .await
        .unwrap(),
        vec![job_id]
    );
}

#[tokio::test]
async fn patch_parent_self_rejected() {
    let orch = seeded_orch().await;
    let (_child_id, child_num) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{child_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": format!("cairn://p/cairn/{child_num}")})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn patch_parent_unknown_uri_rejected() {
    let orch = seeded_orch().await;
    let (_child_id, child_num) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{child_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": "cairn://p/cairn/9999"})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn patch_parent_accepts_a_migrated_thread_number() {
    let orch = seeded_orch().await;
    let (child_id, child_num) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &child_id).await;
    let thread_id = add_thread(&orch, &project_id, "general", Some(3404)).await;

    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{child_num}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"parent": "cairn://p/cairn/3404"})),
        ),
    )
    .await
    .unwrap();

    assert_eq!(
        parent_thread_id_of(&orch, &child_id).await.as_deref(),
        Some(thread_id.as_str())
    );
}

#[tokio::test]
async fn an_adopted_child_wakes_the_thread_without_minting_a_subscription() {
    let orch = seeded_orch().await;
    let (child_id, child_num) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &child_id).await;
    let thread_id = add_thread(&orch, &project_id, "thread-ux", None).await;
    let session = cairn_core::threads::ensure_thread_session(&orch.db.local, &thread_id)
        .await
        .unwrap();

    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{child_num}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"parent": "cairn://p/cairn/t/thread-ux"})),
        ),
    )
    .await
    .unwrap();

    assert_eq!(
        cairn_core::internal::orchestrator::wakes::issue_watchers(
            &orch.db.local,
            &format!("cairn://p/cairn/{child_num}")
        )
        .await
        .unwrap(),
        vec![session.clone()]
    );
    let subscriptions: Vec<String> = orch
        .db
        .local
        .query_all(
            "SELECT job_id FROM wake_subscriptions WHERE source_kind = 'issue' AND source_ref = ?1",
            (format!("cairn://p/cairn/{child_num}"),),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    assert!(
        subscriptions.is_empty(),
        "adoption routes by the edge, not by a minted row: {subscriptions:?}"
    );
    assert_eq!(
        cairn_core::internal::orchestrator::wakes::coordinated_children_for_job(
            &orch.db.local,
            &session
        )
        .await
        .unwrap()
        .open_uris(),
        vec![format!("cairn://p/cairn/{child_num}")]
    );
}

#[tokio::test]
async fn an_issue_filed_from_a_thread_defaults_to_that_thread() {
    let orch = seeded_orch().await;
    let (seed_id, _) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &seed_id).await;
    let (thread_id, session, run_id) =
        seed_thread_session_run(&orch, &project_id, "thread-ux").await;

    let (child_id, child_num) =
        create_issue_as_run(&orch, &run_id, "Filed by the thread", None).await;

    assert_eq!(
        parent_thread_id_of(&orch, &child_id).await.as_deref(),
        Some(thread_id.as_str())
    );
    assert_eq!(parent_issue_id_of(&orch, &child_id).await, None);
    assert_eq!(
        parent_job_id_of(&orch, &child_id).await,
        Some(session.clone()),
        "a thread edge retains the authenticated filing job as creator provenance"
    );

    let overview =
        crate::read::produce_cairn_resource(&orch, &request(), "cairn://p/cairn/t/thread-ux").await;
    assert!(
        overview
            .content
            .contains(&format!("cairn://p/cairn/{child_num}")),
        "the thread's census should list the issue it filed: {}",
        overview.content
    );

    let child_uri = format!("cairn://p/cairn/{child_num}");
    assert_eq!(
        cairn_core::internal::orchestrator::wakes::issue_watchers(&orch.db.local, &child_uri)
            .await
            .unwrap(),
        vec![session.clone()]
    );
    let subscriptions: Vec<String> = orch
        .db
        .local
        .query_all(
            "SELECT job_id FROM wake_subscriptions WHERE source_kind = 'issue' AND source_ref = ?1",
            (child_uri.clone(),),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    assert!(
        subscriptions.is_empty(),
        "the edge routes the child; nothing is minted: {subscriptions:?}"
    );
}

#[tokio::test]
async fn a_subagent_of_a_thread_files_for_that_thread() {
    let orch = seeded_orch().await;
    let (seed_id, _) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &seed_id).await;
    let (thread_id, session, _run_id) =
        seed_thread_session_run(&orch, &project_id, "thread-ux").await;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO jobs(id, parent_job_id, project_id, status, node_name, uri_segment, \
             created_at, updated_at) \
             VALUES ('thread-task', '{session}', '{project_id}', 'running', 'Explore', 'explore', 2, 2)"
        ),
    )
    .await;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) \
             VALUES ('run-thread-task', '{project_id}', 'thread-task', 'live', 2, 2)"
        ),
    )
    .await;

    let (child_id, _) =
        create_issue_as_run(&orch, "run-thread-task", "Filed by a sub-agent", None).await;

    assert_eq!(
        parent_thread_id_of(&orch, &child_id).await.as_deref(),
        Some(thread_id.as_str())
    );
}

#[tokio::test]
async fn only_the_parent_thread_creates_its_child_threads() {
    let orch = seeded_orch().await;
    let (_number, _job, issue_run) = seed_running_node(&orch).await;
    let project_id: String = orch
        .db
        .local
        .query_opt_text("SELECT project_id FROM jobs WHERE id = 'job-stop'", ())
        .await
        .unwrap()
        .unwrap();
    let (parent_id, session, parent_run) =
        seed_thread_session_run(&orch, &project_id, "execution").await;
    let (_, _, other_run) = seed_thread_session_run(&orch, &project_id, "harness").await;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO jobs(id, parent_job_id, project_id, status, node_name, uri_segment, \
             created_at, updated_at) \
             VALUES ('execution-task', '{session}', '{project_id}', 'running', 'Explore', 'explore', 2, 2)"
        ),
    )
    .await;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) \
             VALUES ('run-execution-task', '{project_id}', 'execution-task', 'live', 2, 2)"
        ),
    )
    .await;
    let create = |name: &str| {
        change_item(
            "cairn://p/cairn/t/execution/threads",
            ChangeMode::Append,
            Some(serde_json::json!({"name": name, "jurisdiction": "A narrow watch"})),
        )
    };
    let children = || async {
        orch.db
            .local
            .query_all(
                "SELECT name FROM threads WHERE parent_thread_id = ?1 ORDER BY name",
                (parent_id.clone(),),
                |row| cairn_core_base::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap()
    };

    for (run, name, acts_for) in [
        (Some(other_run.as_str()), "from-harness", "acts for harness"),
        (Some(issue_run.as_str()), "from-issue", "acts for no thread"),
        (None, "from-nobody", "acts for no thread"),
    ] {
        let refused = match run {
            Some(run) => apply_as_run(&orch, &create(name), run).await,
            None => apply(&orch, &create(name)).await,
        }
        .unwrap_err()
        .error;
        assert!(
            refused.contains("only cairn://p/cairn/t/execution itself")
                && refused.contains(acts_for),
            "{name}: {refused}"
        );
    }
    assert!(children().await.is_empty());

    apply_as_run(&orch, &create("from-session"), &parent_run)
        .await
        .unwrap();
    apply_as_run(&orch, &create("from-task"), "run-execution-task")
        .await
        .unwrap();
    assert!(children().await.is_empty());
    cairn_core::operator_requests::create_thread::testing::accept_newest(&orch).await;
    cairn_core::operator_requests::create_thread::testing::accept_newest(&orch).await;
    assert_eq!(children().await, vec!["from-session", "from-task"]);
}

#[tokio::test]
async fn a_child_threads_claim_and_tenet_proposal_reach_its_parent_instead() {
    let orch = seeded_orch().await;
    let (_number, _job, _issue_run) = seed_running_node(&orch).await;
    let project_id: String = orch
        .db
        .local
        .query_opt_text("SELECT project_id FROM jobs WHERE id = 'job-stop'", ())
        .await
        .unwrap()
        .unwrap();
    let (parent_id, _session, parent_run) =
        seed_thread_session_run(&orch, &project_id, "execution").await;
    let created = apply_as_run(
        &orch,
        &change_item(
            "cairn://p/cairn/t/execution/threads",
            ChangeMode::Append,
            Some(serde_json::json!({"name": "latency", "charter": "Latency metrics"})),
        ),
        &parent_run,
    )
    .await
    .unwrap();
    assert!(
        created.starts_with("The thread does not exist yet; request cairn://requests/")
            && created.contains("is with the operator, and the verdict will wake you.")
            && created.matches("Adjusted:").count() == 1
            && created.contains("Adjusted: `payload` charter → jurisdiction"),
        "{created}"
    );
    cairn_core::operator_requests::create_thread::testing::accept_newest(&orch).await;
    let (child_id, jurisdiction) = orch
        .db
        .local
        .query_one(
            "SELECT id, jurisdiction FROM threads WHERE parent_thread_id = ?1",
            (parent_id.clone(),),
            |row| {
                Ok((
                    cairn_core_base::storage::RowExt::text(row, 0)?,
                    cairn_core_base::storage::RowExt::opt_text(row, 1)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(jurisdiction.as_deref(), Some("Latency metrics"));
    let child_session = cairn_core::threads::ensure_thread_session(&orch.db.local, &child_id)
        .await
        .unwrap();
    exec_sql(
        &orch,
        format!(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) \
             VALUES ('run-latency', '{project_id}', '{child_session}', 'live', 3, 3)"
        ),
    )
    .await;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO jobs(id, parent_job_id, project_id, status, node_name, uri_segment, \
             created_at, updated_at) \
             VALUES ('latency-task', '{child_session}', '{project_id}', 'running', 'Explore', 'explore', 3, 3)"
        ),
    )
    .await;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) \
             VALUES ('run-latency-task', '{project_id}', 'latency-task', 'live', 3, 3)"
        ),
    )
    .await;
    let owner = cairn_fleet::project_services::ServiceOwner::Thread {
        id: child_id.clone(),
        home: cairn_uri::ThreadHome::parse_child("execution", "latency").unwrap(),
    };
    let service_job = cairn_fleet::project_services::rows::ensure_service_job(
        &orch.db.local,
        &project_id,
        &owner,
        "probe",
    )
    .await
    .unwrap();
    let service_run = cairn_core::internal::project_services::mint_service_run(
        &orch.db.local,
        &project_id,
        &service_job,
    )
    .await
    .unwrap();

    for (run, home) in [
        (
            "run-latency",
            "cairn://p/cairn/t/execution/latency".to_string(),
        ),
        (
            "run-latency-task",
            "cairn://p/cairn/t/execution/latency/task/explore".to_string(),
        ),
        (
            service_run.as_str(),
            "cairn://p/cairn/t/execution/latency/services/probe".to_string(),
        ),
    ] {
        let request = McpCallbackRequest {
            run_id: Some(run.to_string()),
            tool: "write".into(),
            ..Default::default()
        };
        let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, &request)
            .await
            .unwrap_or_else(|error| panic!("{run} did not authenticate: {error}"));
        assert_eq!(agent.home, home, "{run}");
    }
    let to_parent = || async {
        orch.db
            .local
            .query_all(
                "SELECT content FROM messages WHERE channel_id = ?1 ORDER BY created_at",
                (parent_id.clone(),),
                |row| cairn_core_base::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap()
    };
    async fn count(orch: &Orchestrator, sql: &str) -> i64 {
        orch.db
            .local
            .query_opt_i64(sql, ())
            .await
            .unwrap()
            .unwrap_or(0)
    }

    threads::REPORTING_LINE_READ_FAILS.with(|fails| fails.set(true));
    for item in [
        change_item(
            "cairn://operator",
            ChangeMode::Append,
            Some(serde_json::json!({"content": "Unread line"})),
        ),
        change_item(
            "cairn://p/cairn/tenets",
            ChangeMode::Append,
            Some(serde_json::json!({"statement": "Unread lines are refused."})),
        ),
    ] {
        let refused = apply_as_run(&orch, &item, "run-latency")
            .await
            .unwrap_err()
            .error;
        assert!(
            refused.contains("reporting line could not be read")
                && refused.contains("Nothing was sent"),
            "{refused}"
        );
    }
    threads::REPORTING_LINE_READ_FAILS.with(|fails| fails.set(false));
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM operator_messages").await,
        0
    );
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM tenets").await, 0);
    assert!(to_parent()
        .await
        .iter()
        .all(|message| !message.contains("Unread line")));

    for target in [
        "cairn://operator",
        "cairn://operator/imessage",
        "cairn://operator/telegram",
    ] {
        let claimed = apply_as_run(
            &orch,
            &change_item(
                target,
                ChangeMode::Append,
                Some(serde_json::json!({"content": format!("p99 regressed 40% on the merge route ({target})")})),
            ),
            "run-latency",
        )
        .await
        .unwrap();
        assert!(
            claimed.starts_with("The operator was not told.")
                && claimed.contains(
                    "went to your parent cairn://p/cairn/t/execution as cairn://p/cairn/messages/"
                ),
            "{target}: {claimed}"
        );
    }
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM channel_outbound").await,
        0
    );
    let from_task = apply_as_run(
        &orch,
        &change_item(
            "cairn://operator",
            ChangeMode::Append,
            Some(serde_json::json!({
                "content": "The probe found a second slow route"
            })),
        ),
        "run-latency-task",
    )
    .await
    .unwrap();
    assert!(
        from_task.starts_with("The operator was not told.") && !from_task.contains("Adjusted:"),
        "a child's task reports to the parent too: {from_task}"
    );
    assert!(
        to_parent()
            .await
            .iter()
            .any(|message| message.contains("The probe found a second slow route")),
        "delivered to the parent"
    );
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM operator_messages").await,
        0
    );
    let delivered = to_parent().await;
    assert!(
        delivered.iter().any(
            |message| message.contains("p99 regressed 40% on the merge route")
                && message.contains("cairn://p/cairn/t/execution/latency")
        ),
        "{delivered:?}"
    );

    let proposed = apply_as_run(
        &orch,
        &change_item(
            "cairn://p/cairn/tenets",
            ChangeMode::Append,
            Some(serde_json::json!({
                "statement": "Latency budgets are set per route.",
                "rationale": "One budget hides the slow route.",
                "supersedes": [12]
            })),
        ),
        "run-latency",
    )
    .await
    .unwrap();
    assert!(
        proposed.starts_with("Sent proposal to parent; no tenet was proposed."),
        "{proposed}"
    );
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM tenets").await, 0);
    let delivered = to_parent().await;
    assert!(
        delivered.iter().any(
            |message| message.contains("Latency budgets are set per route.")
                && message.contains("One budget hides the slow route.")
                && message.contains("cairn://p/cairn/tenets/12")
        ),
        "{delivered:?}"
    );
}

#[tokio::test]
async fn an_explicit_parent_beats_the_creating_thread() {
    let orch = seeded_orch().await;
    let (seed_id, _) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &seed_id).await;
    let (_thread_id, session, run_id) =
        seed_thread_session_run(&orch, &project_id, "thread-ux").await;
    let other_thread = add_thread(&orch, &project_id, "thread-ops", None).await;
    let (parent_issue_id, parent_num) = add_issue(&orch, &project_id, "Parent").await;

    let (to_other_thread, _) = create_issue_as_run(
        &orch,
        &run_id,
        "Handed to another thread",
        Some("cairn://p/cairn/t/thread-ops"),
    )
    .await;
    assert_eq!(
        parent_thread_id_of(&orch, &to_other_thread)
            .await
            .as_deref(),
        Some(other_thread.as_str())
    );

    let (to_issue, _) = create_issue_as_run(
        &orch,
        &run_id,
        "Filed under an issue",
        Some(&format!("cairn://p/cairn/{parent_num}")),
    )
    .await;
    assert_eq!(
        parent_issue_id_of(&orch, &to_issue).await.as_deref(),
        Some(parent_issue_id.as_str())
    );
    assert_eq!(
        parent_thread_id_of(&orch, &to_issue).await,
        None,
        "the two columns stay one edge"
    );
    assert_eq!(
        parent_job_id_of(&orch, &to_issue).await.as_deref(),
        Some(session.as_str()),
        "an issue parent still records the node that filed the child"
    );
}

#[tokio::test]
async fn an_issue_filed_outside_a_thread_stays_unparented() {
    let orch = seeded_orch().await;
    let (_number, _job_id, run_id) = seed_running_node(&orch).await;

    let (from_execution, _) = create_issue_as_run(&orch, &run_id, "Filed by a builder", None).await;
    assert_eq!(parent_thread_id_of(&orch, &from_execution).await, None);
    assert_eq!(parent_issue_id_of(&orch, &from_execution).await, None);
}

#[tokio::test]
async fn a_thread_filing_into_another_project_infers_no_parent() {
    let orch = seeded_orch().await;
    let (seed_id, _) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &seed_id).await;
    let (_thread_id, _session, run_id) =
        seed_thread_session_run(&orch, &project_id, "thread-ux").await;
    project_crud::create_db(
        &orch.db.local,
        &RealClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: None,
            name: "Other".to_string(),
            key: "OTHER".to_string(),
            repo_path: tempfile::tempdir()
                .unwrap()
                .keep()
                .to_string_lossy()
                .to_string(),
        },
    )
    .await
    .unwrap();

    apply_as_run(
        &orch,
        &change_item(
            "cairn://p/OTHER/issues",
            ChangeMode::Append,
            Some(serde_json::json!({"title": "Filed across projects"})),
        ),
        &run_id,
    )
    .await
    .unwrap();

    let edges = orch
        .db
        .local
        .query_all(
            "SELECT parent_issue_id, parent_thread_id FROM issues WHERE title = 'Filed across projects'",
            (),
            |row| {
                Ok((
                    cairn_core_base::storage::RowExt::opt_text(row, 0)?,
                    cairn_core_base::storage::RowExt::opt_text(row, 1)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(edges, vec![(None, None)]);
}

#[tokio::test]
async fn adopting_under_a_thread_drops_the_inherited_branch() {
    let orch = seeded_orch().await;
    let (parent_num, _job_id, _run_id) = seed_running_node(&orch).await;
    let parent_issue = cairn_core::issues::relations::issue_id_for_project_number(
        &orch.db.local,
        "cairn",
        parent_num,
    )
    .await
    .unwrap()
    .unwrap();
    let project_id = project_id_of(&orch, &parent_issue).await;
    add_thread(&orch, &project_id, "thread-ux", None).await;
    let (child_id, child_num) = add_issue(&orch, &project_id, "Child").await;

    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{child_num}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"parent": format!("cairn://p/cairn/{parent_num}")})),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        parent_branch_of(&orch, &child_id).await.as_deref(),
        Some("agent/builder"),
        "an issue parent confers its integration branch"
    );

    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{child_num}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"parent": "cairn://p/cairn/t/thread-ux"})),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        parent_branch_of(&orch, &child_id).await,
        None,
        "a thread parent leaves the child on the project base"
    );
}

#[tokio::test]
async fn parent_round_trips_between_thread_issue_and_none() {
    let orch = seeded_orch().await;
    let (child_id, child_num) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &child_id).await;
    let thread_id = add_thread(&orch, &project_id, "thread-ux", None).await;
    let (parent_id, parent_num) = add_issue(&orch, &project_id, "Parent").await;
    let child_uri = format!("cairn://p/cairn/{child_num}");
    let thread = serde_json::json!("cairn://p/cairn/t/thread-ux");
    let issue = serde_json::json!(format!("cairn://p/cairn/{parent_num}"));
    let none = serde_json::Value::Null;

    let steps: [(serde_json::Value, Option<&str>, Option<&str>); 6] = [
        (thread.clone(), None, Some(thread_id.as_str())),
        (issue.clone(), Some(parent_id.as_str()), None),
        (thread.clone(), None, Some(thread_id.as_str())),
        (none.clone(), None, None),
        (issue, Some(parent_id.as_str()), None),
        (none, None, None),
    ];
    for (parent, expected_issue, expected_thread) in steps {
        apply(
            &orch,
            &change_item(
                &child_uri,
                ChangeMode::Patch,
                Some(serde_json::json!({"parent": parent})),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            (
                parent_issue_id_of(&orch, &child_id).await.as_deref(),
                parent_thread_id_of(&orch, &child_id).await.as_deref()
            ),
            (expected_issue, expected_thread),
            "after adopting under {parent:?}"
        );
    }
}

#[tokio::test]
async fn patch_parent_unknown_thread_rejected() {
    let orch = seeded_orch().await;
    let (_child_id, child_num) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{child_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": "cairn://p/cairn/t/thread-nobody"})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn patch_parent_cross_project_thread_rejected() {
    let orch = seeded_orch().await;
    let (_child_id, child_num) = seed_issue(&orch).await;
    let repo_path = tempfile::tempdir()
        .unwrap()
        .keep()
        .to_string_lossy()
        .to_string();
    let other = project_crud::create_db(
        &orch.db.local,
        &RealClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: None,
            name: "Agg".to_string(),
            key: "AGG".to_string(),
            repo_path,
        },
    )
    .await
    .unwrap();
    add_thread(&orch, &other.id, "thread-elsewhere", None).await;

    let item = change_item(
        &format!("cairn://p/cairn/{child_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": "cairn://p/AGG/t/thread-elsewhere"})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn patch_parent_rejects_descendant_and_home_relative_uris() {
    let orch = seeded_orch().await;
    let (child_id, child_num) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &child_id).await;
    add_thread(&orch, &project_id, "thread-ux", None).await;

    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{child_num}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"parent": "cairn://p/cairn/t/thread-ux/chat"})),
        ),
    )
    .await
    .unwrap_err();

    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{child_num}"),
            ChangeMode::Patch,
            Some(serde_json::json!({"parent": "cairn:~/"})),
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(parent_thread_id_of(&orch, &child_id).await, None);
}

#[tokio::test]
async fn patch_parent_cross_project_rejected() {
    let orch = seeded_orch().await;
    let (_child_id, child_num) = seed_issue(&orch).await;
    let repo_path = tempfile::tempdir()
        .unwrap()
        .keep()
        .to_string_lossy()
        .to_string();
    let other = project_crud::create_db(
        &orch.db.local,
        &RealClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: None,
            name: "Agg".to_string(),
            key: "AGG".to_string(),
            repo_path,
        },
    )
    .await
    .unwrap();
    let (_agg_id, agg_num) = add_issue(&orch, &other.id, "AggParent").await;
    let item = change_item(
        &format!("cairn://p/cairn/{child_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": format!("cairn://p/AGG/{agg_num}")})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn patch_parent_cycle_rejected() {
    let orch = seeded_orch().await;
    let (a_id, a_num) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &a_id).await;
    let (_b_id, b_num) = add_issue(&orch, &project_id, "B").await;
    let adopt = change_item(
        &format!("cairn://p/cairn/{a_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": format!("cairn://p/cairn/{b_num}")})),
    );
    apply(&orch, &adopt).await.unwrap();
    let cycle = change_item(
        &format!("cairn://p/cairn/{b_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": format!("cairn://p/cairn/{a_num}")})),
    );
    apply(&orch, &cycle).await.unwrap_err();
}

#[tokio::test]
async fn patch_parent_malformed_uri_rejected() {
    let orch = seeded_orch().await;
    let (_child_id, child_num) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{child_num}"),
        ChangeMode::Patch,
        Some(serde_json::json!({"parent": "not-a-uri"})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn delete_removes_issue() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Delete,
        None,
    );
    apply(&orch, &item).await.unwrap();
    assert!(issue_crud::get(&orch.db.local, &issue_id)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn delete_rejects_payload() {
    let orch = seeded_orch().await;
    let (_, number) = seed_issue(&orch).await;
    let item = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Delete,
        Some(serde_json::json!({"force": true})),
    );
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn delete_unknown_issue_errors() {
    let orch = seeded_orch().await;
    seed_issue(&orch).await;
    let item = change_item("cairn://p/cairn/9999", ChangeMode::Delete, None);
    apply(&orch, &item).await.unwrap_err();
}

#[tokio::test]
async fn patch_execution_agent_snapshot_updates_stored_snapshot() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let snapshot_json = serde_json::json!({
            "recipe": {"id":"r","name":"R","description":null,"trigger":"manual","nodes":[],"edges":[]},
            "agents": {"builder": {"id":"builder","name":"Builder","description":"","prompt":"old","tools":[],"selection":{"backend":"claude","model":"sonnet"},"disallowedTools":null,"skills":null,"fence":"ask"}},
            "skills": {},
            "triggerContext": {"issueId": issue_id, "projectId":"p","triggerType":"manual"},
            "createdAt": 1
        })
        .to_string();
    let issue_id_for_insert = issue_id.clone();
    orch.db
            .local
            .write(|conn| {
                let issue_id = issue_id_for_insert.clone();
                let snapshot_json = snapshot_json.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                         VALUES ('exec-x','r',?1,(SELECT project_id FROM issues WHERE id=?1),'running',1,1,?2)",
                        (issue_id.as_str(), snapshot_json.as_str()),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

    let item = change_item(
        &format!("cairn://p/cairn/{number}/executions/1"),
        ChangeMode::Patch,
        Some(serde_json::json!({
            "agent": "builder",
            "snapshot": {"id":"builder","name":"Builder","description":"","prompt":"new","tools":[],"selection":{"backend":"claude","model":"sonnet"},"disallowedTools":null,"skills":null,"fence":"ask"}
        })),
    );
    apply(&orch, &item).await.unwrap();

    let json = orch
        .db
        .local
        .query_opt_text("SELECT snapshot FROM executions WHERE id='exec-x'", ())
        .await
        .unwrap()
        .unwrap();
    let snap = cairn_core::config::snapshot_migrate::load(&json).unwrap();
    assert_eq!(snap.agents["builder"].prompt, "new");
}

async fn seed_blocked_condition(orch: &Orchestrator) -> i32 {
    let (issue_id, number) = seed_issue(orch).await;
    let snapshot_json = serde_json::json!({
        "recipe": {"id":"r","name":"R","description":null,"trigger":"manual","nodes":[
            {"id":"check-risk","nodeType":"condition","name":"Check risk","position":{"x":0.0,"y":0.0},
             "conditionConfig":{"conditionType":"programmatic","expression":"true","ports":["yes","no"],"onError":"block"}}
        ],"edges":[]},
        "agents": {},
        "skills": {},
        "triggerContext": {"issueId": issue_id, "projectId":"p","triggerType":"manual"},
        "createdAt": 1
    })
    .to_string();
    orch.db
        .local
        .write(|conn| {
            let issue_id = issue_id.clone();
            let snapshot_json = snapshot_json.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                     VALUES ('exec-c','r',?1,(SELECT project_id FROM issues WHERE id=?1),'running',1,1,?2)",
                    (issue_id.as_str(), snapshot_json.as_str()),
                )
                .await?;
                conn.execute(
                    "INSERT INTO condition_evaluations(id, execution_id, recipe_node_id, outcome, result_port, error_message, evaluated_at)
                     VALUES ('ce-1','exec-c','check-risk','blocked','','response timed out',1)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    number
}

#[tokio::test]
async fn patch_execution_reevaluate_routes_a_blocked_condition() {
    let orch = seeded_orch().await;
    let number = seed_blocked_condition(&orch).await;
    let uri = format!("cairn://p/cairn/{number}/executions/1");

    apply(
        &orch,
        &change_item(
            &uri,
            ChangeMode::Patch,
            Some(serde_json::json!({"reevaluate": "check-risk"})),
        ),
    )
    .await
    .unwrap();

    let evaluations = cairn_core::action_runs::queries::list_condition_evaluations_for_execution(
        &orch.db.local,
        "exec-c",
    )
    .await
    .unwrap();
    let outcomes: Vec<_> = evaluations
        .iter()
        .map(|e| (e.outcome, e.result_port.clone()))
        .collect();
    assert_eq!(
        outcomes,
        [
            (cairn_core::models::ConditionOutcome::Blocked, None),
            (
                cairn_core::models::ConditionOutcome::Routed,
                Some("yes".to_string())
            ),
        ]
    );

    apply(
        &orch,
        &change_item(
            &uri,
            ChangeMode::Patch,
            Some(serde_json::json!({"reevaluate": "check-risk"})),
        ),
    )
    .await
    .unwrap_err();
}

#[tokio::test]
async fn patch_execution_reevaluate_refuses_unknown_nodes_and_mixed_shapes() {
    let orch = seeded_orch().await;
    let number = seed_blocked_condition(&orch).await;
    let uri = format!("cairn://p/cairn/{number}/executions/1");

    apply(
        &orch,
        &change_item(
            &uri,
            ChangeMode::Patch,
            Some(serde_json::json!({"reevaluate": "no-such-node"})),
        ),
    )
    .await
    .unwrap_err();

    apply(
        &orch,
        &change_item(
            &uri,
            ChangeMode::Patch,
            Some(serde_json::json!({"reevaluate": "check-risk", "agent": "builder"})),
        ),
    )
    .await
    .unwrap_err();
}

fn dummy_value(ty: cairn_common::contract::KeyType) -> serde_json::Value {
    use cairn_common::contract::KeyType;
    match ty {
        KeyType::Str => serde_json::json!("sample"),
        KeyType::Bool => serde_json::json!(true),
        KeyType::Int => serde_json::json!(1),
        KeyType::Duration => serde_json::json!("90s"),
        KeyType::Float => serde_json::json!(1.0),
        KeyType::Array(_) => serde_json::json!([]),
        KeyType::Object => serde_json::json!({}),
        KeyType::Any => serde_json::Value::Null,
    }
}

fn required_payload(spec: &cairn_common::contract::MutationSpec) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    for key in spec.required {
        map.insert(key.key.to_string(), dummy_value(key.ty));
    }
    serde_json::Value::Object(map)
}

fn sample_resource(kind: cairn_uri::ResourceKind, mode: ChangeMode) -> CairnResource {
    use cairn_uri::ResourceKind as K;
    let uri = match kind {
        K::Mcp => {
            if matches!(mode, ChangeMode::Create) {
                "cairn://mcp"
            } else {
                "cairn://mcp/playwright"
            }
        }
        K::Project => "cairn://p/cairn",
        K::Settings => "cairn://settings",
        K::SettingsSection => "cairn://settings/storage",
        K::ExecutionOutput => "cairn://p/cairn/1/1/builder/batches/7/items/0/output",
        K::Projects => "cairn://projects",
        K::ProjectSettings => "cairn://p/cairn/settings",
        K::ProjectSettingsSection => "cairn://p/cairn/settings/channels",
        K::ProjectPreferences => "cairn://p/cairn/preferences",
        K::ProjectIssues => "cairn://p/cairn/issues",
        K::Posts => "cairn://posts",
        K::Post => "cairn://posts/1",
        K::ProjectTenets => "cairn://p/cairn/tenets",
        K::ProjectHeadlines => "cairn://p/cairn/headlines",
        K::ProjectNotices => "cairn://p/cairn/notices",
        K::ProjectTenet => "cairn://p/cairn/tenets/1",
        K::ProjectAll => "cairn://p/cairn/all",
        K::Channels => "cairn://channels",
        K::ChannelsConversation => "cairn://channels/telegram/-100123",
        K::ProjectEventFeedback => "cairn://p/cairn/events/feedback",
        K::Operator => "cairn://operator",
        K::OperatorTransport => "cairn://operator/imessage",
        K::ProjectThreads => "cairn://p/cairn/threads",
        K::Thread => "cairn://p/cairn/t/design-review",
        K::ProjectMessages => "cairn://p/cairn/messages",
        K::ProjectTerminal => "cairn://p/cairn/terminal/dev",
        K::ProjectBrowser => "cairn://p/cairn/browser/main",
        K::NodeBrowser => "cairn://p/cairn/1/1/builder/browser/main",
        K::TaskBrowser => "cairn://p/cairn/1/1/builder/task/sub/browser/main",
        K::Issue => "cairn://p/cairn/1",
        K::IssueExecutions => "cairn://p/cairn/1/executions",
        K::IssueExecution => "cairn://p/cairn/1/executions/2",
        K::IssueMessages => "cairn://p/cairn/1/messages",
        K::IssueComment => "cairn://p/cairn/1/comments/1",
        K::Node => "cairn://p/cairn/1/1/builder",
        K::Task => "cairn://p/cairn/1/1/builder/task/sub",
        K::NodeMessages => "cairn://p/cairn/1/1/builder/messages",
        K::NodeProgress => "cairn://p/cairn/1/1/builder/progress",
        K::NodeRebase => "cairn://p/cairn/1/1/builder/rebase",
        K::NodeUpstreamSync => "cairn://p/cairn/1/1/builder/upstream-sync",
        K::NodePreview => "cairn://p/cairn/1/1/builder/preview",
        K::IssuePreview => "cairn://p/cairn/1/preview",
        K::ProjectMetrics => "cairn://p/cairn/metrics",
        K::ProjectMetric => "cairn://p/cairn/metrics/execution.queue-wait-p95",
        K::ProjectRoadmaps => "cairn://p/cairn/roadmaps",
        K::ProjectRoadmap => "cairn://p/cairn/roadmaps/device-pairing",
        K::ProjectChannels => "cairn://p/cairn/channels",
        K::ProjectLinearChannel => "cairn://p/cairn/channels/linear",
        K::ProjectLinearSession => "cairn://p/cairn/channels/linear/sessions/3",
        K::NodeArtifact => "cairn://p/cairn/1/1/builder/plan",
        K::NodePage => "cairn://p/cairn/1/1/builder/pages/board",
        K::NodeTerminal => "cairn://p/cairn/1/1/builder/terminal/dev",
        K::NodeRepl => "cairn://p/cairn/1/1/builder/repl/analysis",
        K::NodeCalls => "cairn://p/cairn/1/1/builder/calls",
        K::NodeCall => "cairn://p/cairn/1/1/builder/calls/12",
        K::TaskCalls => "cairn://p/cairn/1/1/builder/task/sub/calls",
        K::TaskCall => "cairn://p/cairn/1/1/builder/task/sub/calls/12",
        K::NodeBatch => "cairn://p/cairn/1/1/builder/batches/ba0e0085",
        K::TaskBatch => "cairn://p/cairn/1/1/builder/task/sub/batches/ba0e0085",
        K::TaskTerminal => "cairn://p/cairn/1/1/builder/task/sub/terminal/dev",
        K::TaskMessages => "cairn://p/cairn/1/1/builder/task/sub/messages",
        K::TaskArtifact => "cairn://p/cairn/1/1/builder/task/sub/result",
        K::JobTodos => "cairn://p/cairn/1/1/builder/todos",
        K::HomeFeed => "cairn://p/cairn/1/1/builder/feed",
        K::NodeWakes => "cairn://p/cairn/1/1/builder/wakes",
        K::NodeTasks => "cairn://p/cairn/1/1/builder/tasks",
        K::NodeQuestions => "cairn://p/cairn/1/1/builder/questions",
        K::NodeQuestion => "cairn://p/cairn/1/1/builder/questions/q-1",
        K::NodePermission => "cairn://p/cairn/1/1/builder/permissions/perm-1",
        K::TaskPermission => "cairn://p/cairn/1/1/builder/task/sub/permissions/perm-1",
        K::TaskPermissions => "cairn://p/cairn/1/1/builder/task/sub/permissions",
        K::TaskQuestion => "cairn://p/cairn/1/1/builder/task/sub/questions/q-1",
        K::TaskQuestions => "cairn://p/cairn/1/1/builder/task/sub/questions",
        K::Bug => "cairn://bug",
        K::DevLaunchTicket => "cairn://dev/launch-ticket",
        K::Skills => "cairn://skills",
        K::Skill => "cairn://skills/testing",
        K::ProjectSkills => "cairn://p/cairn/skills",
        K::ProjectSkill => "cairn://p/cairn/skills/testing",
        K::ProjectReferences => "cairn://p/cairn/references",
        K::ProjectReference => "cairn://p/cairn/references/openpnp",
        K::Packs => "cairn://packs",
        K::Pack => "cairn://packs/matlab",
        K::Labels => "cairn://labels",
        K::Label => "cairn://labels/bug",
        K::Agents => "cairn://agents",
        K::Agent => "cairn://agents/build",
        K::ProjectAgents => "cairn://p/cairn/agents",
        K::ProjectAgent => "cairn://p/cairn/agents/build",
        K::Addons => "cairn://addons",
        K::Addon => "cairn://addons/inspect",
        K::ProjectAddons => "cairn://p/cairn/addons",
        K::ProjectAddon => "cairn://p/cairn/addons/inspect",
        K::Actions => "cairn://actions",
        K::Action => "cairn://actions/example",
        K::ProjectActions => "cairn://p/cairn/actions",
        K::ProjectAction => "cairn://p/cairn/actions/example",
        K::NodeAgentCalls => "cairn://p/cairn/1/1/builder/agent-calls",
        K::Executors => "cairn://executors",
        K::Executor => "cairn://executors/bglab-ub",
        K::ExecutorLease => "cairn://executors/bglab-ub/lease",
        K::Routes => "cairn://routes",
        K::Route => "cairn://routes/notify-on-attention",
        K::ProjectRoutes => "cairn://p/cairn/routes",
        K::ProjectRoute => "cairn://p/cairn/routes/notify-on-attention",
        K::Responses => "cairn://responses",
        K::Response => "cairn://responses/summarize",
        K::ProjectResponses => "cairn://p/cairn/responses",
        K::ProjectResponse => "cairn://p/cairn/responses/summarize",
        K::Requests => "cairn://requests",
        K::Request => "cairn://requests/request-1",
        K::Grant => "cairn://grants/grant-1",
        K::ModelsSession => "cairn://models/sessions/session-1",
        K::ModelsEmbeddings => "cairn://models/embeddings",
        K::Inference => "cairn://inference",
        K::InferenceDeployment => "cairn://inference/deployments/dsv4f-tp2",
        K::ModelsAccounts => "cairn://models/accounts",
        K::ModelsCatalog => "cairn://models/catalog",
        K::ModelsAccount => "cairn://models/accounts/acc_1",
        K::ModelsClients => "cairn://models/clients",
        K::ModelsClient => "cairn://models/clients/cli_0011223344556677",
        K::ModelsClientMessages => "cairn://models/clients/cli_0011223344556677/messages",
        K::InferencePools => "cairn://inference/pools",
        K::InferenceRequests => "cairn://inference/requests",
        K::InferenceModels => "cairn://inference/models",
        K::InferenceModel => "cairn://inference/models/Qwen/Qwen3-Embedding-4B",
        K::InferenceProfiles => "cairn://inference/profiles",
        K::InferenceProfile => "cairn://inference/profiles/embed",
        K::InferenceGeneration => "cairn://inference/generations/g1",
        K::InferenceRuns => "cairn://inference/runs",
        K::InferenceRun => "cairn://inference/runs/7",
        K::InferenceVerification => {
            "cairn://inference/verifications/4f0c1a2b-0000-4000-8000-000000000001"
        }
        K::ProjectAttachment => "cairn://p/cairn/4647/attachments/1",
        K::ProjectImage => "cairn://p/cairn/4647/images/1",
        K::ProjectEventEndpoints => "cairn://p/cairn/events/endpoints",
        K::ProjectEventEndpoint => "cairn://p/cairn/events/endpoints/bugs",
        K::ProjectService => "cairn://p/cairn/services/echo",
        K::ProjectPublish => "cairn://p/cairn/publish",
        K::ProjectCheckRequest => "cairn://p/cairn/check-requests/req-1",
        K::ProjectRequest => "cairn://p/cairn/requests/req-1",
        K::NodeChecks => "cairn://p/cairn/1/1/builder/checks",
        K::TaskChecks => "cairn://p/cairn/1/1/builder/task/sub/checks",
        K::ThreadChildren => "cairn://p/cairn/t/harness/threads",
        K::ThreadQueue => "cairn://p/cairn/t/harness/queue",
        K::ProjectQueue => "cairn://p/cairn/queue",
        K::ThreadDb => "cairn://p/cairn/t/harness/db",
        K::ThreadDbSchema => "cairn://p/cairn/t/harness/db/schema",
        K::ThreadDbTable => "cairn://p/cairn/t/harness/db/attempts",
        K::ThreadDbRow => "cairn://p/cairn/t/harness/db/attempts/1",
        K::ThreadService => "cairn://p/cairn/t/harness/services/tutor",
        K::ThreadTool => "cairn://p/cairn/t/harness/tools/probe",
        K::NodeTool => "cairn://p/cairn/1/1/builder/tools/probe",
        K::ThreadQuestions => "cairn://p/cairn/t/harness/questions",
        K::ThreadQuestion => "cairn://p/cairn/t/harness/questions/q-1",
        K::ThreadBuckets => "cairn://p/cairn/t/harness/buckets",
        K::ThreadBucket => "cairn://p/cairn/t/harness/buckets/data/runs/a.json",
        K::NodeScratch => "cairn://p/cairn/1/1/builder/scratch/log.txt",
        K::ThreadScratch => "cairn://p/cairn/t/harness/child-x/scratch/log.txt",
        other => {
            panic!("sample_resource: {other:?} carries a mutation but has no sample URI; add one")
        }
    };
    let resource = cairn_uri::delegate_thread_descendant(
        cairn_uri::parse_uri(uri)
            .unwrap_or_else(|| panic!("sample_resource URI failed to parse: {uri}")),
    )
    .unwrap_or_else(|error| panic!("sample_resource URI {uri} failed to resolve: {error}"));
    assert_eq!(
        resource.kind(),
        kind,
        "sample_resource URI {uri} resolved to a different kind",
    );
    resource
}

#[tokio::test]
async fn upstream_sync_read_and_patch_refuse_a_different_authenticated_job() {
    let orch = seeded_orch().await;
    let (number, _, _) = seed_running_node(&orch).await;
    exec_sql(
        &orch,
        "INSERT INTO jobs(id, project_id, node_name, status, created_at, updated_at, uri_segment)
         SELECT 'other-job', project_id, 'Builder', 'running', 1, 1, 'builder'
         FROM jobs WHERE id = 'job-stop'"
            .to_string(),
    )
    .await;
    exec_sql(
        &orch,
        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
         SELECT 'other-run', project_id, id, 'live', 1, 1 FROM jobs WHERE id = 'other-job'"
            .to_string(),
    )
    .await;
    let target = format!("cairn://p/cairn/{number}/1/builder/upstream-sync");
    let mut request = request();
    request.run_id = Some("other-run".to_string());
    let body = crate::produce_cairn_resource(&orch, &request, &target)
        .await
        .content;
    assert!(body.contains("Unauthorized: upstream sync"), "{body}");
    let item = change_item(
        &target,
        ChangeMode::Patch,
        Some(serde_json::json!({
            "coordinate": {"episodeId": "episode", "issueHead": "issue", "forkTip": "fork", "upstreamTip": "upstream"}
        })),
    );
    let result = dispatch_resource_change(&orch, &request, 0, &item, false).await;
    assert!(
        matches!(result, Err(failure) if failure.error.contains("Unauthorized: upstream sync"))
    );
}

#[tokio::test]
async fn contract_mutations_all_have_dispatch_arms() {
    const SENTINEL: &str = "no dispatch arm handles it";
    let orch = seeded_orch().await;
    for contract in cairn_common::contract::RESOURCE_CONTRACTS {
        for spec in contract.mutations {
            let resource = sample_resource(contract.kind, spec.mode);
            let item = change_item(&resource.to_uri(), spec.mode, Some(required_payload(spec)));
            if let Err(failure) = dispatch_resource_change(&orch, &request(), 0, &item, true).await
            {
                assert!(
                    !failure.error.contains(SENTINEL),
                    "contract advertises {:?} mode={} but no dispatch arm handles it: {}",
                    contract.kind,
                    mode_name(spec.mode),
                    failure.error
                );
            }
        }
    }
}

async fn gate_parity_mismatches(
    orch: &Orchestrator,
    kinds: &[cairn_uri::ResourceKind],
    advertises: impl Fn(cairn_uri::ResourceKind, ChangeMode) -> Option<&'static MutationSpec>,
) -> Vec<String> {
    const UNSUPPORTED: &str = "Unsupported resource mutation";
    let pre_gate_refusal = |kind| match kind {
        cairn_uri::ResourceKind::ProjectTenet => Some(cairn_tenets::WHOLE_TENET_REFUSAL),
        cairn_uri::ResourceKind::NodePreview | cairn_uri::ResourceKind::IssuePreview => {
            Some(cairn_common::contract::PREVIEW_LIVE_RETIRED)
        }
        _ => None,
    };
    let carried_as_create = |kind, mode| {
        mode == ChangeMode::Replace
            && matches!(
                kind,
                cairn_uri::ResourceKind::NodeArtifact | cairn_uri::ResourceKind::TaskArtifact
            )
    };
    let carried_as_comment = |kind, mode, error: &str| {
        kind == cairn_uri::ResourceKind::IssueComments
            && mode == ChangeMode::Append
            && cairn_common::contract::mutation_spec(
                cairn_uri::ResourceKind::Issue,
                ChangeMode::Append,
            )
            .is_some_and(|spec| error.contains(&format!("for '{}'", spec.label)))
    };
    let samples = cairn_uri::samples::every_resource_variant();
    let mut mismatches = Vec::new();
    for &kind in kinds {
        let Some(sample) = samples.iter().find(|sample| sample.resource.kind() == kind) else {
            mismatches.push(format!("no canonical sample for {kind:?}"));
            continue;
        };
        let uri = sample.resource.to_uri();
        for &mode in ChangeMode::ALL {
            if matches!(mode, ChangeMode::Apply | ChangeMode::Revert) {
                continue;
            }
            let context = format!("{uri} ({kind:?}) mode={}", mode_name(mode));
            match advertises(kind, mode) {
                Some(spec) => {
                    let item = change_item(&uri, mode, Some(required_payload(spec)));
                    if let Err(failure) = gate_resource_change(0, &item, &sample.resource) {
                        if failure.error.contains(UNSUPPORTED) {
                            mismatches.push(format!(
                                "advertised mutation refused by the gate: {context}: {}",
                                failure.error
                            ));
                        }
                    }
                }
                None => {
                    let item = change_item(&uri, mode, None);
                    let refused =
                        match dispatch_resource_change(orch, &request(), 0, &item, true).await {
                            Ok(change) => Err(change.summary),
                            Err(failure) => {
                                if failure.error.contains(UNSUPPORTED)
                                    || pre_gate_refusal(kind).is_some_and(|r| failure.error == r)
                                    || (carried_as_create(kind, mode)
                                        && failure
                                            .error
                                            .contains(super::artifacts::REPLACE_NEEDS_A_BODY))
                                    || carried_as_comment(kind, mode, &failure.error)
                                {
                                    Ok(())
                                } else {
                                    Err(failure.error)
                                }
                            }
                        };
                    if let Err(outcome) = refused {
                        mismatches.push(format!(
                            "unadvertised mutation not refused at the gate: {context}: {outcome}"
                        ));
                    }
                }
            }
        }
    }
    mismatches
}

#[tokio::test]
async fn unadvertised_mutations_are_refused_at_the_gate() {
    let orch = seeded_orch().await;
    let kinds: Vec<_> = cairn_common::contract::RESOURCE_CONTRACTS
        .iter()
        .map(|contract| contract.kind)
        .collect();
    let mismatches =
        gate_parity_mismatches(&orch, &kinds, cairn_common::contract::mutation_spec).await;
    assert!(
        mismatches.is_empty(),
        "{} contract/gate mismatches:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

#[tokio::test]
async fn gate_parity_catches_a_contract_that_omits_a_handled_mode() {
    use cairn_uri::ResourceKind as K;
    assert!(cairn_common::contract::mutation_spec(K::Issue, ChangeMode::Patch).is_some());
    let orch = seeded_orch().await;
    let drifted = |kind, mode| {
        if (kind, mode) == (K::Issue, ChangeMode::Patch) {
            None
        } else {
            cairn_common::contract::mutation_spec(kind, mode)
        }
    };
    let mismatches = gate_parity_mismatches(&orch, &[K::Issue], drifted).await;
    assert_eq!(mismatches.len(), 1, "{mismatches:#?}");
    assert!(
        mismatches[0].contains("not refused at the gate") && mismatches[0].contains("mode=patch"),
        "{}",
        mismatches[0]
    );
}

#[tokio::test]
async fn thread_subtree_mutations_all_have_dispatch_arms() {
    const SENTINEL: &str = "no dispatch arm handles it";
    let orch = seeded_orch().await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-thr', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-dr', 'p-thr', 'design-review', 2, 2);",
        )
        .await
        .unwrap();

    let mut covered = 0;
    for path in [
        "plan",
        "todos",
        "tasks",
        "wakes",
        "questions",
        "messages",
        "permissions",
        "progress",
        "terminal/smoke",
        "repl/analysis",
        "browser",
        "artifact",
        "task/probe",
        "task/probe/todos",
        "task/probe/messages",
        "task/probe/artifact",
        "task/probe/return",
        "task/probe/permissions",
        "task/probe/terminal/build",
        "task/probe/browser",
    ] {
        let uri = format!("cairn://p/cairn/t/design-review/{path}");
        let delegated = cairn_uri::delegate_thread_descendant(
            cairn_uri::parse_uri(&uri).expect("a thread path parses"),
        )
        .unwrap_or_else(|error| panic!("{path} must delegate: {error}"));
        let Some(contract) = cairn_common::contract::contract_for(delegated.kind()) else {
            continue;
        };
        for spec in contract.mutations {
            let item = change_item(&uri, spec.mode, Some(required_payload(spec)));
            if let Err(failure) = dispatch_resource_change(&orch, &request(), 0, &item, true).await
            {
                assert!(
                    !failure.error.contains(SENTINEL),
                    "a thread's {path} advertises {:?} mode={} with no dispatch arm behind it: {}",
                    delegated.kind(),
                    mode_name(spec.mode),
                    failure.error
                );
            }
            covered += 1;
        }
    }
    assert!(
        covered >= 15,
        "only {covered} thread-subtree mutations were exercised; this test is not \
         covering what it claims"
    );
}

#[tokio::test]
async fn thread_subtree_mutations_resolve_their_owning_job() {
    let orch = seeded_orch().await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-thr', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-dr', 'p-thr', 'design-review', 2, 2);",
        )
        .await
        .unwrap();
    let session = cairn_core::threads::ensure_thread_session(&orch.db.local, "t-dr")
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO jobs (id, parent_job_id, project_id, status, node_name, uri_segment, created_at, updated_at) VALUES ('j-probe', ?1, 'p-thr', 'running', 'probe', 'probe', 3, 3)",
            (session.as_str(),),
        )
        .await
        .unwrap();

    for (path, mode, payload) in [
        (
            "repl/analysis",
            ChangeMode::Create,
            Some(serde_json::json!({"interpreter": "python"})),
        ),
        (
            "todos",
            ChangeMode::Replace,
            Some(serde_json::json!({"todos": []})),
        ),
        (
            "wakes",
            ChangeMode::Append,
            Some(serde_json::json!({"subscribe": {"kind": "checks"}})),
        ),
        (
            "task/probe/todos",
            ChangeMode::Replace,
            Some(serde_json::json!({"todos": []})),
        ),
    ] {
        let uri = format!("cairn://p/cairn/t/design-review/{path}");
        let item = change_item(&uri, mode, payload);
        if let Err(failure) = dispatch_resource_change(&orch, &request(), 0, &item, false).await {
            assert!(
                !failure.error.contains("/0/0/"),
                "a thread's {path} leaked the reserved coordinate: {}",
                failure.error
            );
            assert!(
                !failure.error.contains("No node found")
                    && !failure.error.contains("no dispatch arm handles it"),
                "a thread's {path} could not resolve its owning job: {}",
                failure.error
            );
        }
    }
}

#[tokio::test]
async fn an_executor_role_patch_is_described_applied_and_validated() {
    let orch = seeded_orch().await;
    let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let patch = |payload: serde_json::Value| {
        change_item("cairn://executors/local", ChangeMode::Patch, Some(payload))
    };

    dispatch_resource_change(
        &orch,
        &request(),
        0,
        &patch(serde_json::json!({ "role": "inferenceOnly" })),
        true,
    )
    .await
    .unwrap_or_else(|failure| panic!("{}", failure.error));
    assert_eq!(
        orch.fleet
            .machine_role(cairn_config::fleet::COLOCATED_EXECUTOR_ID),
        cairn_config::fleet::MachineRole::General,
        "a dry run changes nothing"
    );

    dispatch_resource_change(
        &orch,
        &request(),
        0,
        &patch(serde_json::json!({ "role": "inferenceOnly" })),
        false,
    )
    .await
    .expect_err("the inference-only role requires enrollment");
    assert_eq!(
        orch.fleet
            .machine_role(cairn_config::fleet::COLOCATED_EXECUTOR_ID),
        cairn_config::fleet::MachineRole::General
    );

    dispatch_resource_change(
        &orch,
        &request(),
        0,
        &patch(serde_json::json!({ "role": "gpu" })),
        true,
    )
    .await
    .expect_err("an unknown role is refused");
}

#[tokio::test]
async fn advertised_aliases_are_honored_by_dispatch() {
    const MISSING: &str = "Missing required payload key";
    let orch = seeded_orch().await;
    for contract in cairn_common::contract::RESOURCE_CONTRACTS {
        for spec in contract.mutations {
            let aliased = spec
                .required
                .iter()
                .chain(spec.optional.iter())
                .filter(|k| !k.aliases.is_empty());
            for key in aliased {
                let mut map = serde_json::Map::new();
                for req in spec.required {
                    map.insert(req.key.to_string(), dummy_value(req.ty));
                }
                map.remove(key.key);
                let alias = key.aliases[0];
                map.insert(alias.to_string(), dummy_value(key.ty));
                let resource = sample_resource(contract.kind, spec.mode);
                let item = change_item(
                    &resource.to_uri(),
                    spec.mode,
                    Some(serde_json::Value::Object(map)),
                );
                if let Err(failure) =
                    dispatch_resource_change(&orch, &request(), 0, &item, true).await
                {
                    assert!(
                        !failure.error.contains(MISSING),
                        "{:?} mode={} does not honor alias '{}' for key '{}': {}",
                        contract.kind,
                        mode_name(spec.mode),
                        alias,
                        key.key,
                        failure.error
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn agent_resource_writes_preserve_or_narrow_the_stored_fence() {
    use serde_json::json;

    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let create = |payload| change_item("cairn://agents", ChangeMode::Create, Some(payload));
    let patch = |payload| {
        change_item(
            "cairn://agents/fence-fixture",
            ChangeMode::Patch,
            Some(payload),
        )
    };
    let stored_path = orch.config_dir.join("agents/fence-fixture.md");
    apply_as_run(
        &orch,
        &create(json!({"name": "Fence Fixture", "description": "Fixture", "prompt": "Fixture"})),
        &run_id,
    )
    .await
    .unwrap();
    let before = std::fs::read_to_string(&stored_path).unwrap();

    for payload in [
        json!({"fence": "allow"}),
        json!({"sandbox": "full"}),
        json!({"onEscape": "allow"}),
    ] {
        let mut new_agent = payload.clone();
        new_agent["name"] = json!("Rejected Fence");
        new_agent["description"] = json!("Fixture");
        new_agent["prompt"] = json!("Fixture");
        for item in [create(new_agent), patch(payload)] {
            let error = apply_as_run(&orch, &item, &run_id).await.unwrap_err();
            assert!(error.error.contains("in Settings"), "{error:?}");
        }
        assert!(!orch.config_dir.join("agents/rejected-fence.md").exists());
        assert_eq!(std::fs::read_to_string(&stored_path).unwrap(), before);
    }

    apply_as_run(&orch, &patch(json!({"fence": "deny"})), &run_id)
        .await
        .unwrap();
    assert_eq!(
        cairn_core::agents::parse_agent_markdown(&std::fs::read_to_string(stored_path).unwrap())
            .unwrap()
            .fence,
        Some(cairn_core::models::Fence::Deny),
    );
}

fn write_fence_agent_pack(orch: &Orchestrator, fence: &str) {
    use cairn_config::library::{test_support::*, LibraryKind};

    install_pack_lock(&orch.config_dir, "fixture", &[]);
    write_item(
        &pack_root(&orch.config_dir, "fixture"),
        LibraryKind::Agent,
        "fence-fixture",
        &format!("---\nname: Fence Fixture\ndescription: Fixture\nfence: {fence}\n---\n\nFixture"),
    );
}

#[tokio::test]
async fn agent_resource_create_cannot_shadow_a_narrower_fence() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    write_fence_agent_pack(&orch, "deny");

    let item = change_item(
        "cairn://agents",
        ChangeMode::Create,
        Some(serde_json::json!({
            "name": "Fence Fixture", "description": "Fixture", "prompt": "Fixture", "fence": "ask"
        })),
    );
    let error = apply_as_run(&orch, &item, &run_id).await.unwrap_err();
    assert!(error.error.contains("in Settings"), "{error:?}");
    assert!(!orch.config_dir.join("agents/fence-fixture.md").exists());

    let path = write_agent_layers(&orch, PACK_AGENT, UNREADABLE_FENCE_AGENT);
    std::fs::remove_file(&path).unwrap();
    let create = |fence: Option<&str>| {
        let mut payload = serde_json::json!({
            "name": "Fence Fixture", "description": "Fixture", "prompt": "Fixture"
        });
        if let Some(fence) = fence {
            payload["fence"] = serde_json::json!(fence);
        }
        change_item("cairn://agents", ChangeMode::Create, Some(payload))
    };
    for fence in [Some("ask"), None] {
        let error = apply_as_run(&orch, &create(fence), &run_id)
            .await
            .unwrap_err();
        assert!(error.error.contains("in Settings"), "{error:?}");
        assert!(error.error.contains("can't be read"), "{error:?}");
        assert!(!path.exists());
    }
    apply_as_run(&orch, &create(Some("deny")), &run_id)
        .await
        .unwrap();
    assert!(path.exists());
}

#[tokio::test]
async fn agent_resource_create_never_replaces_a_broken_file_at_its_own_path() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    for broken in [RETIRED_KEY_AGENT, UNREADABLE_FENCE_AGENT] {
        let path = write_agent_layers(&orch, broken, PACK_AGENT);
        let create = change_item(
            "cairn://agents",
            ChangeMode::Create,
            Some(serde_json::json!({
                "name": "Fence Fixture", "description": "Fixture", "prompt": "Fixture", "fence": "deny"
            })),
        );
        let error = apply_as_run(&orch, &create, &run_id).await.unwrap_err();
        assert!(error.error.contains("already exists"), "{error:?}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), broken);
    }
}

#[tokio::test]
async fn agent_resource_delete_cannot_expose_a_wider_fence() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    write_fence_agent_pack(&orch, "ask");
    let create = change_item(
        "cairn://agents",
        ChangeMode::Create,
        Some(serde_json::json!({
            "name": "Fence Fixture", "description": "Fixture", "prompt": "Fixture", "fence": "deny"
        })),
    );
    apply_as_run(&orch, &create, &run_id).await.unwrap();
    let path = orch.config_dir.join("agents/fence-fixture.md");
    let before = std::fs::read(&path).unwrap();

    let delete = change_item("cairn://agents/fence-fixture", ChangeMode::Delete, None);
    let error = apply_as_run(&orch, &delete, &run_id).await.unwrap_err();
    assert!(error.error.contains("cairn:~/questions"), "{error:?}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

fn write_agent_layers(orch: &Orchestrator, workspace: &str, pack: &str) -> std::path::PathBuf {
    use cairn_config::library::{test_support::*, LibraryKind};

    write_fence_agent_pack(orch, "ask");
    write_item(
        &pack_root(&orch.config_dir, "fixture"),
        LibraryKind::Agent,
        "fence-fixture",
        pack,
    );
    write_item(
        &orch.config_dir,
        LibraryKind::Agent,
        "fence-fixture",
        workspace,
    )
}

const PACK_AGENT: &str = "---\nname: Packed\ndescription: d\n---\n\nPacked";
const RETIRED_KEY_AGENT: &str = "---\nname: Old\ndescription: d\ntier: lg\n---\n\nOld";
const UNREADABLE_FENCE_AGENT: &str = "---\nname: [Old\nfence: deny\n---\n\nOld";

#[tokio::test]
async fn agents_can_delete_a_definition_that_no_longer_parses() {
    use cairn_core::config::agents::resolve_agent;

    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let roots = || cairn_config::library::LibraryRoots::workspace(&orch.config_dir);
    for broken in [
        RETIRED_KEY_AGENT,
        "---\nname: Old\ndescription: d\nmodel: opus\n---\n\nOld",
        "no frontmatter",
    ] {
        for payload in [None, Some(serde_json::json!({"layer": "workspace"}))] {
            for beneath in [PACK_AGENT, RETIRED_KEY_AGENT] {
                let path = write_agent_layers(&orch, broken, beneath);
                let blocked = resolve_agent(&roots(), "fence-fixture").unwrap_err();
                assert!(blocked.to_string().contains("mode:\"delete\""), "{blocked}");

                let delete = change_item(
                    "cairn://agents/fence-fixture",
                    ChangeMode::Delete,
                    payload.clone(),
                );
                apply_as_run(&orch, &delete, &run_id).await.unwrap();
                assert!(!path.exists());
                match resolve_agent(&roots(), "fence-fixture") {
                    Ok(resolved) => {
                        assert_eq!(beneath, PACK_AGENT);
                        assert_eq!(resolved.item.name, "Packed");
                    }
                    Err(error) => {
                        assert_eq!(beneath, RETIRED_KEY_AGENT);
                        assert!(error.to_string().contains("`tier:`"), "{error}");
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn agents_cannot_widen_a_fence_by_deleting_around_a_definition_that_does_not_parse() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let deny = "---\nname: Old\ndescription: d\nfence: deny\n---\n\nOld";
    let unreadable = UNREADABLE_FENCE_AGENT;
    for (deleted, beneath) in [
        (
            "---\nname: Old\ndescription: d\ntier: lg\nfence: deny\n---\n\nOld",
            PACK_AGENT,
        ),
        (unreadable, PACK_AGENT),
        (
            "---\nname: Old\ndescription: d\nfence: narrow\n---\n\nOld",
            PACK_AGENT,
        ),
        (deny, RETIRED_KEY_AGENT),
        (RETIRED_KEY_AGENT, unreadable),
    ] {
        let path = write_agent_layers(&orch, deleted, beneath);
        for payload in [None, Some(serde_json::json!({"layer": "workspace"}))] {
            let delete = change_item("cairn://agents/fence-fixture", ChangeMode::Delete, payload);
            let error = apply_as_run(&orch, &delete, &run_id).await.unwrap_err();
            assert!(error.error.contains("cairn:~/questions"), "{error:?}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), deleted);
        }
    }
}

#[tokio::test]
async fn executions_append_refuses_a_malformed_override_before_starting() {
    let orch = seeded_orch().await;
    for (kind, id, body) in [
        (
            "agents",
            "agent",
            include_str!("../../../../../packs/core/agents/agent.md"),
        ),
        (
            "agents",
            "review",
            include_str!("../../../../../packs/core/agents/review.md"),
        ),
        (
            "addons",
            "plan",
            include_str!("../../../../../packs/core/addons/plan.md"),
        ),
    ] {
        let directory = orch.config_dir.join(kind);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(format!("{id}.md")), body).unwrap();
    }
    let (_, number) = seed_issue(&orch).await;
    let target = format!("cairn://p/cairn/{number}/executions");

    let append = |overrides: serde_json::Value| {
        change_item(
            &target,
            ChangeMode::Append,
            Some(serde_json::json!({"addons": ["plan"], "overrides": overrides})),
        )
    };

    for (overrides, expected) in [
        (serde_json::json!({"witout": ["review"]}), "`agents`"),
        (serde_json::json!({"without": ["review"]}), "review:false"),
        (
            serde_json::json!({"agents": {"agent": {"fence": "allow"}}}),
            "permission boundary",
        ),
    ] {
        let error = preview(&orch, &append(overrides)).await.unwrap_err().error;
        assert!(error.contains(expected), "{error}");
    }

    preview(
        &orch,
        &append(serde_json::json!({"agents": {"agent": {"models": ["lg"]}}})),
    )
    .await
    .unwrap();
}

async fn corpus(orch: &Orchestrator) -> Vec<cairn_core::models::Post> {
    orch.db
        .local
        .list_posts(PostScope::Corpus, 0, Some(10))
        .await
        .unwrap()
}

#[tokio::test]
async fn posts_require_a_live_authenticated_identity_and_reject_forged_provenance() {
    let orch = seeded_orch().await;
    let item = change_item(
        "cairn://posts",
        ChangeMode::Append,
        Some(serde_json::json!({"content": "identity required"})),
    );
    apply(&orch, &item).await.unwrap_err();
    assert!(corpus(&orch).await.is_empty());

    let forged = |content: &str| {
        change_item(
            "cairn://posts",
            ChangeMode::Append,
            Some(serde_json::json!({
                "content": content,
                "author": {"kind": "machine", "deviceId": "attacker"}
            })),
        )
    };

    apply(&orch, &forged("forged")).await.unwrap_err();
    assert!(corpus(&orch).await.is_empty());

    let (number, _, run_id) = seed_running_node(&orch).await;
    apply_as_run(&orch, &forged("forged with a session"), &run_id)
        .await
        .unwrap_err();
    assert!(corpus(&orch).await.is_empty());

    apply_as_run(
        &orch,
        &change_item(
            "cairn://posts",
            ChangeMode::Append,
            Some(serde_json::json!({"content": "honest"})),
        ),
        &run_id,
    )
    .await
    .unwrap();
    let posts = corpus(&orch).await;
    assert_eq!(posts.len(), 1);
    assert_eq!(
        posts[0].author,
        cairn_common::identity::PrincipalRef::Agent {
            node: format!("cairn://p/cairn/{number}/1/builder"),
            run_id: Some(run_id.clone()),
        }
    );
}

#[tokio::test]
async fn posts_capture_live_agent_authorship_and_only_accept_own_project_scope() {
    let orch = seeded_orch().await;
    let (number, _, run_id) = seed_running_node(&orch).await;

    let workspace = change_item(
        "cairn://posts",
        ChangeMode::Append,
        Some(serde_json::json!({"title": "Workspace", "content": "shared"})),
    );
    apply_as_run(&orch, &workspace, &run_id).await.unwrap();

    let project = change_item(
        "cairn://posts",
        ChangeMode::Append,
        Some(serde_json::json!({
            "title": "Project",
            "content": "scoped",
            "scope": "CAIRN"
        })),
    );
    apply_as_run(&orch, &project, &run_id).await.unwrap();

    let posts = orch
        .db
        .local
        .list_posts(PostScope::Corpus, 0, Some(10))
        .await
        .unwrap();
    assert_eq!(posts.len(), 2);
    let captured = posts
        .iter()
        .find(|post| post.title.as_deref() == Some("Project"))
        .unwrap();
    assert!(captured.project_id.is_some());
    assert_eq!(
        captured.author,
        cairn_common::identity::PrincipalRef::Agent {
            node: format!("cairn://p/cairn/{number}/1/builder"),
            run_id: Some(run_id.clone()),
        }
    );
    assert_eq!(captured.appearance.principal(), &captured.author);
    let evidence = captured.appearance.evidence();
    assert_eq!(
        evidence.transport,
        cairn_common::identity::AppearanceTransport::ResourcePatch
    );
    assert_eq!(
        evidence.verification.status(),
        cairn_common::identity::VerificationStatus::Verified
    );
    assert_eq!(evidence.verification.session(), Some(run_id.as_str()));

    let project_posts = orch
        .db
        .local
        .list_posts(PostScope::Project("cairn"), 0, Some(10))
        .await
        .unwrap();
    assert_eq!(project_posts.len(), 1);
    assert_eq!(project_posts[0].title.as_deref(), Some("Project"));

    let unrelated = change_item(
        "cairn://posts",
        ChangeMode::Append,
        Some(serde_json::json!({
            "content": "must not land",
            "scope": "OTHER"
        })),
    );
    apply_as_run(&orch, &unrelated, &run_id).await.unwrap_err();
    assert_eq!(
        orch.db
            .local
            .list_posts(PostScope::Corpus, 0, Some(10))
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn post_reads_are_complete_ordered_and_limited_without_mutating_query() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let matching = change_item(
        "cairn://posts",
        ChangeMode::Append,
        Some(serde_json::json!({"title": "Needle", "content": "old match"})),
    );
    let created = apply_as_run(&orch, &matching, &run_id).await.unwrap();
    let post = orch
        .db
        .local
        .list_posts(PostScope::Corpus, 0, Some(1))
        .await
        .unwrap()
        .remove(0);

    let watch = format!(
        r#"{{subscribe:{{kind:"post",ref:"cairn://posts/{}"}}}}"#,
        post.id
    );
    assert!(created.contains(&watch), "{created}");

    for title in ["Newer one", "Newer two"] {
        let item = change_item(
            "cairn://posts",
            ChangeMode::Append,
            Some(serde_json::json!({"title": title, "content": "not a match"})),
        );
        apply_as_run(&orch, &item, &run_id).await.unwrap();
    }
    let params = vec![cairn_common::query::QueryParam {
        key: "limit".into(),
        value: "1".into(),
    }];
    let original = params.clone();
    let rendered = crate::posts::read_posts(
        &orch.db.local,
        PostScope::Corpus,
        &params,
        cairn_core::internal::resource_support::paging::ReadLimits::Paged,
    )
    .await
    .unwrap();
    assert!(rendered.contains("Newer two"), "{rendered}");
    assert!(!rendered.contains("Newer one") && !rendered.contains("Needle"));
    assert_eq!(
        params, original,
        "reading must not consume or rewrite query state"
    );
    let searched = crate::posts::read_posts(
        &orch.db.local,
        PostScope::Corpus,
        &[cairn_common::query::QueryParam {
            key: "search".into(),
            value: "needle".into(),
        }],
        cairn_core::internal::resource_support::paging::ReadLimits::Paged,
    )
    .await
    .unwrap_err();
    assert!(searched.contains("search({items:"), "{searched}");

    for content in ["first comment", "second comment"] {
        let comment = change_item(
            &format!("cairn://posts/{}", post.id),
            ChangeMode::Append,
            Some(serde_json::json!({"content": content})),
        );
        let created = apply_as_run(&orch, &comment, &run_id).await.unwrap();
        assert!(created.contains(&watch), "{created}");
    }

    let json_params = vec![cairn_common::query::QueryParam {
        key: "format".into(),
        value: "json".into(),
    }];
    let json: serde_json::Value = serde_json::from_str(
        &crate::posts::read_post(&orch.db.local, None, post.id, &json_params)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(json["post"]["content"], "old match");
    assert!(json["post"]["author"].is_object());
    assert!(json["post"]["appearance"].is_object());
    assert_eq!(json["comments"].as_array().unwrap().len(), 2);
    assert!(json["comments"][0]["author"].is_object());
    assert!(json["comments"][0]["appearance"].is_object());

    let markdown = crate::posts::read_post(&orch.db.local, None, post.id, &[])
        .await
        .unwrap();
    let first = markdown.find("first comment").unwrap();
    let second = markdown.find("second comment").unwrap();
    assert!(first < second, "comments must render in creation order");
}

async fn seed_other_project(orch: &Orchestrator) -> String {
    project_crud::create_db(
        &orch.db.local,
        &RealClock,
        &CreateProject {
            upstream: None,
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
            id: None,
            name: "Other".to_string(),
            key: "other".to_string(),
            repo_path: tempfile::tempdir()
                .unwrap()
                .keep()
                .to_string_lossy()
                .to_string(),
        },
    )
    .await
    .unwrap()
    .id
}

async fn seed_post(
    orch: &Orchestrator,
    project_id: Option<&str>,
    title: &str,
    content: &str,
) -> i64 {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
        VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
    };
    let author = PrincipalRef::Human {
        issuer: "https://identity.example".to_string(),
        subject: "author".to_string(),
        organization: None,
    };
    let verification = VerificationRecord::new(
        VerificationMethod::JwtOperator,
        VerificationStatus::Verified,
        Some("https://identity.example".to_string()),
        Some("author".to_string()),
        None,
        None,
        VerificationStrength::new("strong").unwrap(),
        900,
        vec![cairn_common::identity::ProofAlgorithm::Ed25519],
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedOperator,
        Address::Invoke { origin: None },
        verification,
        900,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(author.clone(), evidence, vec![], None).unwrap();
    orch.db
        .local
        .create_post(cairn_core::models::CreatePost {
            project_id: project_id.map(str::to_string),
            title: Some(title.to_string()),
            content: content.to_string(),
            author,
            appearance,
        })
        .await
        .unwrap()
        .id
}

async fn read_as(orch: &Orchestrator, run_id: Option<&str>, uri: &str) -> String {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: run_id.map(str::to_string),
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    crate::read_cairn_resource(orch, &request, uri).await
}

#[tokio::test]
async fn the_unaddressed_corpus_renders_only_the_caller_s_own_window() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let other = seed_other_project(&orch).await;
    let own = project_id_for_key(&orch, "cairn").await;

    seed_post(&orch, None, "Everyone", "a workspace observation").await;
    seed_post(&orch, Some(&own), "Ours", "a cairn observation").await;
    seed_post(&orch, Some(&other), "Theirs", "an unrelated observation").await;

    let corpus = read_as(&orch, Some(&run_id), "cairn://posts").await;
    assert!(corpus.contains("Everyone"), "{corpus}");
    assert!(corpus.contains("Ours"), "{corpus}");
    assert!(
        !corpus.contains("Theirs") && !corpus.contains("an unrelated observation"),
        "another project's scoped post must not appear in the unaddressed corpus: {corpus}"
    );

    let searched = read_as(&orch, Some(&run_id), "cairn://posts?search=unrelated").await;
    assert!(
        searched.contains("search({items:") && !searched.contains("Theirs"),
        "posts refuse search= naming the search call: {searched}"
    );

    assert!(
        corpus.find("Ours").unwrap() < corpus.find("Everyone").unwrap(),
        "the window must not disturb newest-first ordering: {corpus}"
    );
}

#[tokio::test]
async fn deliberately_addressed_posts_stay_readable_and_commentable_across_projects() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let other = seed_other_project(&orch).await;
    let theirs = seed_post(&orch, Some(&other), "Theirs", "an unrelated observation").await;

    let collection = read_as(&orch, Some(&run_id), "cairn://p/other/posts").await;
    assert!(
        collection.contains("Theirs") && collection.contains("an unrelated observation"),
        "another project's posts collection is addressed, so it renders: {collection}"
    );

    let post = read_as(&orch, Some(&run_id), &format!("cairn://posts/{theirs}")).await;
    assert!(
        post.contains("an unrelated observation"),
        "a post named by id renders whoever asks: {post}"
    );

    let comment = change_item(
        &format!("cairn://posts/{theirs}"),
        ChangeMode::Append,
        Some(serde_json::json!({"content": "replying from another project"})),
    );
    apply_as_run(&orch, &comment, &run_id)
        .await
        .expect("commenting across projects is allowed");
    assert_eq!(
        orch.db
            .local
            .list_post_comments(theirs)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn an_unresolvable_caller_errors_while_an_operator_reads_the_whole_corpus() {
    let orch = seeded_orch().await;
    seed_running_node(&orch).await;
    let other = seed_other_project(&orch).await;
    seed_post(&orch, Some(&other), "Theirs", "an unrelated observation").await;

    let refused = read_as(&orch, Some("ghost"), "cairn://posts").await;
    assert!(
        !refused.contains("an unrelated observation"),
        "an unresolvable identity must not degrade to the unfiltered corpus: {refused}"
    );

    let operator = read_as(&orch, None, "cairn://posts").await;
    assert!(
        operator.contains("an unrelated observation"),
        "an operator holds no project jurisdiction, so nothing is withheld: {operator}"
    );
}

async fn project_id_for_key(orch: &Orchestrator, key: &str) -> String {
    cairn_core_base::run_context::project_id_by_key(&orch.db.local, key)
        .await
        .unwrap()
}

fn tenet_item(target: &str, mode: ChangeMode, payload: serde_json::Value) -> ChangeItem {
    ChangeItem {
        target: target.to_string(),
        mode,
        payload: Some(payload),
    }
}

#[tokio::test]
async fn the_headlines_seen_patch_is_refused_to_every_resource_caller() {
    let orch = seeded_orch().await;
    let (issue_id, _) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &issue_id).await;
    let (_, _, run) = seed_thread_session_run(&orch, &project_id, "design").await;
    let seen = tenet_item(
        "cairn://p/cairn/headlines",
        ChangeMode::Patch,
        serde_json::json!({"seen": {"thread": "design", "through": 3}}),
    );
    for refusal in [
        apply_as_run(&orch, &seen, &run).await.unwrap_err(),
        apply(&orch, &seen).await.unwrap_err(),
    ] {
        assert!(
            refusal
                .error
                .contains(cairn_core::threads::headlines::OPERATOR_ONLY_REFUSAL),
            "{}",
            refusal.error
        );
    }
}

#[tokio::test]
async fn a_thread_proposes_and_withdraws_tenets_but_never_answers_or_edits_them() {
    let orch = seeded_orch().await;
    let (issue_id, _) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &issue_id).await;
    let (_, _, run) = seed_thread_session_run(&orch, &project_id, "design").await;

    apply_as_run(
        &orch,
        &tenet_item(
            "cairn://p/cairn/tenets",
            ChangeMode::Append,
            serde_json::json!({"question": "How do we ship X?", "options": ["via Y", "via Z"]}),
        ),
        &run,
    )
    .await
    .unwrap_err();

    apply_as_run(
        &orch,
        &tenet_item(
            "cairn://p/cairn/tenets",
            ChangeMode::Append,
            serde_json::json!({"statement": "x".repeat(cairn_tenets::MAX_STATEMENT_CHARS + 1)}),
        ),
        &run,
    )
    .await
    .unwrap_err();
    apply_as_run(
        &orch,
        &tenet_item(
            "cairn://p/cairn/tenets",
            ChangeMode::Append,
            serde_json::json!({"statement": "S.", "rationale": 3}),
        ),
        &run,
    )
    .await
    .unwrap_err();

    let propose = tenet_item(
        "cairn://p/cairn/tenets",
        ChangeMode::Append,
        serde_json::json!({
            "statement": "X ships via Y.",
            "rationale": "Rejected: Z, because it doubles the release time (cairn://p/cairn/1).",
        }),
    );
    apply_as_run(&orch, &propose, &run).await.unwrap();
    let tenet = cairn_tenets::get(&orch.db.local, &project_id, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tenet.row.origin, cairn_tenets::TenetOrigin::Standing);
    assert_eq!(tenet.row.statement, "X ships via Y.");
    assert_eq!(
        tenet.row.rationale.as_deref(),
        Some("Rejected: Z, because it doubles the release time (cairn://p/cairn/1).")
    );
    let entity = crate::tenets::read_entity(&orch.db.local, "cairn", "1", &[])
        .await
        .unwrap();
    assert!(
        entity.contains(
            "X ships via Y.\n\n## Rationale\n\nRejected: Z, because it doubles the release time"
        ),
        "the entity reads the rationale back beneath the statement: {entity}"
    );
    assert_eq!(
        tenet.row.proposer,
        cairn_common::identity::PrincipalRef::Agent {
            node: "cairn://p/cairn/t/design".into(),
            run_id: Some(run.clone()),
        }
    );

    let verdict = tenet_item(
        "cairn://p/cairn/tenets/1",
        ChangeMode::Patch,
        serde_json::json!({"verdict": "yes"}),
    );
    for refusal in [
        apply_as_run(&orch, &verdict, &run).await.unwrap_err(),
        apply(&orch, &verdict).await.unwrap_err(),
    ] {
        assert!(
            refusal.error.contains(cairn_tenets::AGENT_VERDICT_REFUSAL),
            "{}",
            refusal.error
        );
    }

    for edit in [
        tenet_item(
            "cairn://p/cairn/tenets/1",
            ChangeMode::Patch,
            serde_json::json!({"statement": "Something else."}),
        ),
        tenet_item(
            "cairn://p/cairn/tenets/1",
            ChangeMode::Replace,
            serde_json::json!({"statement": "a"}),
        ),
    ] {
        apply_as_run(&orch, &edit, &run).await.unwrap_err();
    }

    let both = tenet_item(
        "cairn://p/cairn/tenets/1",
        ChangeMode::Patch,
        serde_json::json!({"withdraw": true, "verdict": "yes"}),
    );
    assert!(apply_as_run(&orch, &both, &run).await.is_err());

    let withdraw = tenet_item(
        "cairn://p/cairn/tenets/1",
        ChangeMode::Patch,
        serde_json::json!({"withdraw": true}),
    );
    apply_as_run(&orch, &withdraw, &run).await.unwrap();

    for (target, mode) in [
        ("cairn://p/cairn", ChangeMode::Patch),
        ("cairn://p/cairn/settings", ChangeMode::Patch),
    ] {
        for payload in [
            serde_json::json!({"tenetRelease": "answered"}),
            serde_json::json!({"tenet_release": "answered"}),
        ] {
            apply(&orch, &tenet_item(target, mode, payload))
                .await
                .unwrap_err();
        }
    }
}

#[tokio::test]
async fn a_thread_dismisses_evidence_on_its_tenet_through_a_patch() {
    let orch = seeded_orch().await;
    let (issue_id, _) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &issue_id).await;
    let (_, _, run) = seed_thread_session_run(&orch, &project_id, "design").await;
    apply_as_run(
        &orch,
        &tenet_item(
            "cairn://p/cairn/tenets",
            ChangeMode::Append,
            serde_json::json!({"statement": "S."}),
        ),
        &run,
    )
    .await
    .unwrap();
    cairn_tenets::answer(
        &orch.db.local,
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
        orch.services.emitter.as_ref(),
        5,
        &project_id,
        1,
        cairn_tenets::Answer {
            appearance: None,
            verdict: cairn_tenets::Verdict::Yes,
            comment: None,
            principal: cairn_common::identity::PrincipalRef::Machine {
                device_id: "dev".into(),
            },
            revision: 1,
        },
    )
    .await
    .unwrap();
    let tenet_id = cairn_tenets::get(&orch.db.local, &project_id, 1)
        .await
        .unwrap()
        .unwrap()
        .row
        .id;
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO tenet_evidence_events (id, project_id, source_uri, source_kind, dedupe_key,
                 owner_device_id, text, created_at)
               VALUES ('ev-5984', '{project_id}', 'cairn://p/cairn/5984', 'issue_resolution',
                 'k-5984', 'd', 'work', 1);
             INSERT INTO tenet_evidence (id, project_id, tenet_id, event_id, source_uri, sign,
                 confidence, model, owner_device_id, evaluated_at)
               VALUES ('e-5984', '{project_id}', '{tenet_id}', 'ev-5984', 'cairn://p/cairn/5984',
                 'contradicts', 0.7, 'm', 'd', 1);"
        ))
        .await
        .unwrap();

    apply_as_run(
        &orch,
        &tenet_item(
            "cairn://p/cairn/tenets/1",
            ChangeMode::Patch,
            serde_json::json!({"dismiss": {"source": "cairn://p/cairn/5984", "why": "x"}}),
        ),
        &run,
    )
    .await
    .unwrap_err();
    let both = tenet_item(
        "cairn://p/cairn/tenets/1",
        ChangeMode::Patch,
        serde_json::json!({"withdraw": true, "dismiss": {"source": "cairn://p/cairn/5984", "reason": "x"}}),
    );
    assert!(apply_as_run(&orch, &both, &run).await.is_err());

    apply_as_run(
        &orch,
        &tenet_item(
            "cairn://p/cairn/tenets/1",
            ChangeMode::Patch,
            serde_json::json!({"dismiss": {
                "source": "cairn://p/cairn/5984",
                "reason": "routine guard refresh while the condition has not fired",
            }}),
        ),
        &run,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn any_thread_asks_to_retire_an_approved_tenet_and_reads_say_so() {
    let orch = seeded_orch().await;
    let (issue_id, _) = seed_issue(&orch).await;
    let project_id = project_id_of(&orch, &issue_id).await;
    let (_, _, design) = seed_thread_session_run(&orch, &project_id, "design").await;
    let (_, _, other) = seed_thread_session_run(&orch, &project_id, "other").await;
    let patch = |payload: serde_json::Value| {
        tenet_item("cairn://p/cairn/tenets/1", ChangeMode::Patch, payload)
    };
    let answer = |revision: i64| cairn_tenets::Answer {
        appearance: None,
        verdict: cairn_tenets::Verdict::Yes,
        comment: None,
        principal: cairn_common::identity::PrincipalRef::Machine {
            device_id: "dev".into(),
        },
        revision,
    };
    apply_as_run(
        &orch,
        &tenet_item(
            "cairn://p/cairn/tenets",
            ChangeMode::Append,
            serde_json::json!({"statement": "The November run took 40 s."}),
        ),
        &design,
    )
    .await
    .unwrap();
    let retire = patch(serde_json::json!({"retire": true, "reason": "a finished measurement"}));
    apply_as_run(&orch, &retire, &other).await.unwrap_err();
    cairn_tenets::answer(
        &orch.db.local,
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
        orch.services.emitter.as_ref(),
        5,
        &project_id,
        1,
        answer(1),
    )
    .await
    .unwrap();

    for (key, value) in [
        ("statement", serde_json::json!("Other.")),
        ("rationale", serde_json::json!("Other.")),
        ("addition", serde_json::json!("Other.")),
        ("parent", serde_json::json!(2)),
        ("root", serde_json::json!(true)),
        ("governs", serde_json::json!([])),
        ("boundary_with", serde_json::json!([])),
        ("reviewed", serde_json::json!(true)),
        ("withdraw", serde_json::json!(true)),
        (
            "dismiss",
            serde_json::json!({"source": "cairn://p/cairn/1", "reason": "x"}),
        ),
    ] {
        let mut payload = serde_json::json!({"retire": true, "reason": "r"});
        payload[key] = value;
        let refused = apply_as_run(&orch, &patch(payload), &design)
            .await
            .unwrap_err();
        assert!(refused.error.contains("retire"), "{key}: {}", refused.error);
    }
    for (payload, expected) in [
        (serde_json::json!({"retire": true}), "reason"),
        (serde_json::json!({"retire": true, "reason": " "}), "reason"),
        (
            serde_json::json!({"retire": false, "reason": "r"}),
            "payload.retire must be true",
        ),
    ] {
        let refused = apply_as_run(&orch, &patch(payload), &design)
            .await
            .unwrap_err();
        assert!(refused.error.contains(expected), "{}", refused.error);
    }

    let summary = apply_as_run(&orch, &retire, &other).await.unwrap();
    assert!(
        summary.contains("stays in force until he answers"),
        "{summary}"
    );
    let read = || async {
        crate::tenets::read_entity(&orch.db.local, "cairn", "1", &[])
            .await
            .unwrap()
    };
    let waiting = read().await;
    for expected in [
        "# Tenet #1 · approved · retirement awaits verdict",
        "## Retirement awaiting the operator\n\nRevision 2 by cairn/other",
        "- Reason: a finished measurement",
    ] {
        assert!(waiting.contains(expected), "{expected}: {waiting}");
    }
    let withdrawn = apply_as_run(&orch, &patch(serde_json::json!({"withdraw": true})), &other)
        .await
        .unwrap();
    assert!(withdrawn.contains("Withdrew the retirement"), "{withdrawn}");

    apply_as_run(&orch, &retire, &other).await.unwrap();
    cairn_tenets::answer(
        &orch.db.local,
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
        orch.services.emitter.as_ref(),
        1_796_083_200,
        &project_id,
        1,
        answer(3),
    )
    .await
    .unwrap();
    let retired = read().await;
    for expected in [
        "# Tenet #1 · retired\n",
        "; since retired",
        "Retirement at revision 3 approved: yes",
        "Asked by cairn/other: a finished measurement",
        "Retirement at revision 2 withdrawn",
    ] {
        assert!(retired.contains(expected), "{expected}: {retired}");
    }
    let dated = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let id = cairn_core_base::storage::query_opt_text_conn(
                    conn,
                    "SELECT id FROM tenets WHERE number = 1",
                    (),
                )
                .await?
                .unwrap();
                crate::tenets::dated_verdict_rows(conn, vec![id]).await
            })
        })
        .await
        .unwrap();
    assert!(dated[0].1.contains("· retired 2026-"), "{}", dated[0].1);
}

#[tokio::test]
async fn a_terminal_wake_subscribes_to_the_scope_its_ref_names() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               SELECT 'exec-term','recipe',id,project_id,'running',1,1 FROM issues WHERE id='{issue_id}';
             INSERT INTO jobs(id, execution_id, project_id, issue_id, status, uri_segment, node_name, branch, created_at, updated_at)
               SELECT 'job-term','exec-term',project_id,id,'running','builder','builder','agent/test',1,1
               FROM issues WHERE id='{issue_id}';
             INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug)
               VALUES ('t-node','job-term','s-node','bun dev:instance','running',1,'dev');
             INSERT INTO job_terminals(id, project_id, session_id, command, status, created_at, slug)
               SELECT 't-project',project_id,'s-project','bun dev:instance','running',1,'dev'
               FROM issues WHERE id='{issue_id}';"
        ))
        .await
        .unwrap();
    let target = format!("cairn://p/cairn/{number}/1/builder/wakes");
    let subscribe = |reference: &str| {
        change_item(
            &target,
            ChangeMode::Append,
            Some(
                serde_json::json!({"subscribe": {"kind": "terminal", "ref": reference, "on": "exit"}}),
            ),
        )
    };
    let project_uri = "cairn://p/cairn/terminal/dev".to_string();
    let node_uri = format!("cairn://p/cairn/{number}/1/builder/terminal/dev");

    apply(&orch, &subscribe(&project_uri)).await.unwrap();
    apply(&orch, &subscribe("cairn:~/terminal/dev"))
        .await
        .unwrap();

    let mut refs: Vec<String> =
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
            &orch.db.local,
            "job-term",
        )
        .await
        .unwrap()
        .into_iter()
        .filter(|subscription| subscription.source_kind == "process")
        .filter_map(|subscription| subscription.source_ref)
        .collect();
    refs.sort();
    let mut expected = vec![project_uri, node_uri];
    expected.sort();
    assert_eq!(refs, expected);

    apply(&orch, &subscribe("cairn://p/cairn/terminal/missing"))
        .await
        .unwrap_err();
}

#[test]
fn rebuild_ledger_mutations_are_refused_before_dispatch() {
    for target in ["cairn://rebuilds", "cairn://rebuilds/rebuild-1"] {
        let resource = cairn_uri::parse_uri(target).unwrap();
        for mode in ChangeMode::ALL {
            let item = ChangeItem {
                target: target.into(),
                mode: *mode,
                payload: Some(serde_json::json!({"content":"forged outcome"})),
            };
            assert!(
                gate_resource_change(0, &item, &resource).is_err(),
                "{target} {mode:?}"
            );
        }
    }
}

async fn question_attribution_fixture() -> (Orchestrator, i32, String) {
    let orch = seeded_orch().await;
    let (number, job_id, run_id) = seed_running_node(&orch).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&orch.db.local, "cairn")
        .await
        .unwrap();
    let (_, _, answering_run) = seed_thread_session_run(&orch, &project_id, "answerer").await;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO prompts(id, run_id, job_id, questions, created_at, uri_segment, background) \
             VALUES ('question-attribution', '{run_id}', '{job_id}', \
             '[{{\"question\":\"Which path?\",\"options\":[{{\"label\":\"Preserve current fleet queue\",\"description\":\"Keep waiting work ordered\"}}],\"multiSelect\":false}}]', 1, 'q-1', 1)"
        ),
    )
    .await;
    (orch, number, answering_run)
}

#[tokio::test]
async fn question_resource_patch_names_the_actual_answering_node() {
    let (orch, number, answering_run) = question_attribution_fixture().await;
    let mut delivered = orch.prompt_responses.subscribe();
    let reply = apply_as_run(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}/1/builder/questions/q-1"),
            ChangeMode::Patch,
            Some(serde_json::json!({"answers": [{"index": 0, "selection": "Preserve current fleet queue"}], "note": "Keep admission constraints.\nDo not reorder waiting work."})),
        ),
        &answering_run,
    )
    .await
    .unwrap();
    let rendered =
        crate::node::read_question(&orch.db.local, "cairn", number, 1, "builder", None, "q-1")
            .await
            .unwrap();
    assert!(
        rendered.contains("Resolved resource_patch by cairn://p/cairn/t/answerer"),
        "the receipt must name the answering node rather than the asker: {rendered}"
    );
    assert!(reply.contains("Adjusted: `payload.note`"), "{reply}");
    assert!(reply.contains("payload.answers[0].text"), "{reply}");
    let expected =
        "Preserve current fleet queue\n\nKeep admission constraints.\nDo not reorder waiting work.";
    assert!(
        rendered.contains(&format!("## Response\n\n{expected}")),
        "{rendered}"
    );
    let (_, delivered) = delivered.try_recv().expect("the asker receives its answer");
    assert!(delivered.framed.contains(expected), "{}", delivered.framed);
    let answers = delivered.resolution.answers().unwrap();
    assert_eq!(
        answers.answers()[0].selections,
        ["Preserve current fleet queue"]
    );
    assert_eq!(answers.answers()[0].answer, expected);
    let stored = answers.to_stored();
    let decoded = cairn_core::models::question::PromptAnswers::decode_stored(&stored)
        .into_answers(1)
        .unwrap();
    assert_eq!(&decoded, answers, "choice metadata survives persistence");
}

#[tokio::test]
async fn question_resource_patch_never_substitutes_the_asker_for_an_unknown_caller() {
    let (orch, number, _) = question_attribution_fixture().await;
    apply_as_run(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}/1/builder/questions/q-1"),
            ChangeMode::Patch,
            Some(serde_json::json!({"answer": "Do not attribute this to the asker"})),
        ),
        "missing-answering-run",
    )
    .await
    .expect_err("an unresolvable caller must not answer under the asker's identity");
}

#[tokio::test]
async fn question_resource_patch_requires_a_caller_instead_of_impersonating_the_asker() {
    let (orch, number, _) = question_attribution_fixture().await;
    apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}/1/builder/questions/q-1"),
            ChangeMode::Patch,
            Some(serde_json::json!({"answer": "Unattributed answer"})),
        ),
    )
    .await
    .expect_err("a resource patch needs a caller, not the addressed node's identity");
}

#[tokio::test]
async fn issue_message_delivers_one_reader_copy_and_cc_with_sibling_notice() {
    let orch = seeded_orch().await;
    let (number, job, _) = seed_running_node(&orch).await;
    exec_sql(
        &orch,
        "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment) \
         SELECT 'job-sibling', execution_id, 'reviewer', issue_id, project_id, 'Reviewer', 'running', 0, 0, 'reviewer' \
         FROM jobs WHERE id = 'job-stop'"
            .to_string(),
    )
    .await;
    exec_sql(
        &orch,
        "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at) \
         SELECT 'run-sibling', issue_id, project_id, 'job-sibling', 'live', 0, 0 \
         FROM jobs WHERE id = 'job-sibling'"
            .to_string(),
    )
    .await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&orch.db.local, "cairn")
        .await
        .unwrap();
    let (_, cc_job, _) = seed_thread_session_run(&orch, &project_id, "hillclimbing").await;
    let (_, other_job, _) = seed_thread_session_run(&orch, &project_id, "other").await;
    let target = format!("cairn://p/cairn/{number}/messages");
    let cc = serde_json::json!(["cairn://p/cairn/t/hillclimbing", "cairn://p/cairn/t/other"]);
    apply(
        &orch,
        &change_item(
            &target,
            ChangeMode::Append,
            Some(serde_json::json!({
                "content": "channel and cc", "cc": cc, "urgency": "passive"
            })),
        ),
    )
    .await
    .unwrap();

    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM messages WHERE content = 'channel and cc'",
                (),
            )
            .await
            .unwrap(),
        Some(3)
    );
    let channel_id = orch.db.local.query_one(
        "SELECT id FROM messages WHERE channel_type = 'issue' AND channel_id = ?1 AND content = 'channel and cc'",
        (format!("cairn/{number}"),),
        |row| cairn_core_base::storage::RowExt::text(row, 0),
    ).await.unwrap();
    let copy_id = format!("issue-channel:{channel_id}");
    let copy = cairn_core_base::messages::get_message_by_id_async(&orch.db.local, &copy_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(copy.channel_type, cairn_core::models::ChannelType::Direct);
    assert_eq!(
        copy.urgency,
        Some(cairn_core::messages::queued::DeliveryUrgency::Passive)
    );
    let copy_recipients = orch.db.local.query_all(
        "SELECT recipient_job_id FROM message_recipients WHERE message_id = ?1 ORDER BY recipient_job_id",
        (copy_id.clone(),),
        |row| cairn_core_base::storage::RowExt::text(row, 0),
    ).await.unwrap();
    assert_eq!(copy_recipients, vec![job.clone()]);

    let notices = cairn_core::messages::side_channel::peek_pending_side_channel_for_job_async(
        &orch.db.local,
        &job,
    )
    .await
    .unwrap();
    assert!(!notices.iter().any(|notice| {
        serde_json::to_value(notice).unwrap()["content"]
            .as_str()
            .is_some_and(|content| content.contains("channel and cc"))
    }));
    let sibling_notices =
        cairn_core::messages::side_channel::peek_pending_side_channel_for_job_async(
            &orch.db.local,
            "job-sibling",
        )
        .await
        .unwrap();
    assert!(sibling_notices.iter().any(|notice| {
        serde_json::to_value(notice).unwrap()["content"]
            .as_str()
            .is_some_and(|content| content.contains("channel and cc"))
    }));
    for recipient in [&cc_job, &other_job] {
        assert_eq!(orch.db.local.query_opt_i64(
            "SELECT COUNT(*) FROM message_recipients mr JOIN messages m ON m.id = mr.message_id WHERE mr.recipient_job_id = ?1 AND m.content = 'channel and cc'",
            (recipient.clone(),),
        ).await.unwrap(), Some(1));
    }

    let message_id = orch
        .db
        .local
        .query_one(
            "SELECT id FROM messages WHERE channel_type = 'direct' AND content = 'channel and cc' AND id != ?1",
            (copy_id,),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    let message = cairn_core_base::messages::get_message_by_id_async(&orch.db.local, &message_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        message.urgency,
        Some(cairn_core::messages::queued::DeliveryUrgency::Passive)
    );
    let cc_recipients = orch.db.local.query_all(
        "SELECT recipient_job_id FROM message_recipients WHERE message_id = ?1 ORDER BY recipient_job_id",
        (message_id,),
        |row| cairn_core_base::storage::RowExt::text(row, 0),
    ).await.unwrap();
    let mut expected_cc = vec![cc_job.clone(), other_job.clone()];
    expected_cc.sort();
    assert_eq!(cc_recipients, expected_cc);
    for (reader, other) in [
        (&cc_job, "cairn://p/cairn/t/other"),
        (&other_job, "cairn://p/cairn/t/hillclimbing"),
    ] {
        let rendered = cairn_attention::message_render::render_direct_message(&message, reader);
        assert!(
            rendered.contains(&format!("also sent to {other}")),
            "{rendered}"
        );
    }

    let invalid = serde_json::json!({"content": "must not apply", "cc": ["not-an-address"]});
    let issue_error = apply(
        &orch,
        &change_item(&target, ChangeMode::Append, Some(invalid.clone())),
    )
    .await
    .unwrap_err()
    .error;
    let node_error = apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}/1/builder/messages"),
            ChangeMode::Append,
            Some(invalid),
        ),
    )
    .await
    .unwrap_err()
    .error;
    assert_eq!(issue_error, node_error);
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM messages WHERE content = 'must not apply'",
                (),
            )
            .await
            .unwrap(),
        Some(0)
    );
}

async fn seed_running_task(orch: &Orchestrator) {
    exec_sql(
        orch,
        "INSERT INTO jobs(id, parent_job_id, execution_id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at) \
         SELECT 'task-fix', id, execution_id, issue_id, project_id, 'running', 'Build', 'fix-carrier', 2, 2 FROM jobs WHERE id = 'job-stop'"
            .to_string(),
    )
    .await;
    exec_sql(
        orch,
        "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at) \
         SELECT 'run-task', issue_id, project_id, 'task-fix', 'live', 2, 2 FROM jobs WHERE id = 'job-stop'"
            .to_string(),
    )
    .await;
}

pub(super) async fn recipients_of(orch: &Orchestrator, content: &str) -> Vec<String> {
    let content = content.to_string();
    orch.db
        .local
        .read(move |conn| {
            let content = content.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT r.recipient_job_id FROM message_recipients r \
                         JOIN messages m ON m.id = r.message_id \
                         WHERE m.content = ?1 ORDER BY r.position",
                        (content.as_str(),),
                    )
                    .await?;
                let mut jobs = Vec::new();
                while let Some(job) = cairn_core_base::storage::next_opt_text(&mut rows, 0).await? {
                    jobs.push(job);
                }
                Ok(jobs)
            })
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn a_content_append_to_a_node_or_task_address_sends_the_message() {
    let orch = seeded_orch().await;
    let (number, node_job, run) = seed_running_node(&orch).await;
    seed_running_task(&orch).await;
    let node = format!("cairn://p/cairn/{number}/1/builder");
    let task = format!("{node}/task/fix-carrier");

    let append = |target: String, content: &str| {
        change_item(
            &target,
            ChangeMode::Append,
            Some(serde_json::json!({"content": content})),
        )
    };
    let bare = apply(&orch, &append(node.clone(), "to the node"))
        .await
        .unwrap();
    let via_messages = apply(&orch, &append(format!("{node}/messages"), "to the node"))
        .await
        .unwrap();
    assert_eq!(bare, via_messages, "one path, one reply");
    assert!(!bare.contains("Adjusted:"), "{bare}");
    assert_eq!(
        recipients_of(&orch, "to the node").await,
        vec![node_job.clone(), node_job.clone()]
    );

    apply(&orch, &append(task.clone(), "to the task"))
        .await
        .unwrap();
    assert_eq!(recipients_of(&orch, "to the task").await, vec!["task-fix"]);

    apply_as_run(
        &orch,
        &append("cairn:~/task/fix-carrier".into(), "from the parent"),
        &run,
    )
    .await
    .unwrap();
    assert_eq!(
        recipients_of(&orch, "from the parent").await,
        vec!["task-fix"]
    );
}

#[cfg(test)]
#[tokio::test]
async fn desktop_thread_append_records_the_prompt_and_cc_copy_separately() {
    use cairn_common::identity::PrincipalRef;
    use cairn_common::protocol::DispatchOrigin;

    let orch = seeded_orch().await;
    seed_issue(&orch).await;
    let project_id = project_id_for_key(&orch, "cairn").await;
    let thread_id = add_thread(&orch, &project_id, "dispatch-attribution", None).await;
    let cc_thread = add_thread(&orch, &project_id, "dispatch-copy", None).await;
    let req = McpCallbackRequest {
        origin: Some(DispatchOrigin::DesktopOperator),
        ..request()
    };
    let item = change_item(
        "cairn://p/cairn/t/dispatch-attribution",
        ChangeMode::Append,
        Some(serde_json::json!({
            "content": "desktop prompt",
            "cc": ["cairn://p/cairn/t/dispatch-copy"],
        })),
    );
    dispatch_resource_change(&orch, &req, 0, &item, false)
        .await
        .unwrap();

    let provenance = orch
        .db
        .local
        .query_opt_text(
            "SELECT operator_author_provenance FROM messages
             WHERE channel_type = 'thread' AND channel_id = ?1
               AND sender_run_id IS NULL AND content = 'desktop prompt'",
            (thread_id,),
        )
        .await
        .unwrap()
        .expect("desktop append should record operator input in the thread");
    assert_eq!(
        cairn_db::operator_deliveries::author_principal(&provenance),
        Some(PrincipalRef::Machine {
            device_id: orch.anon_device_manager.device_id()
        })
    );
    let cc_job = cairn_core::threads::ensure_thread_session(&orch.db.local, &cc_thread)
        .await
        .unwrap();
    assert_eq!(recipients_of(&orch, "desktop prompt").await, vec![cc_job]);
}

#[tokio::test]
async fn thread_message_addresses_store_the_same_urgency_and_recipients() {
    let orch = seeded_orch().await;
    let (number, cc_job, sender_run) = seed_running_node(&orch).await;
    let project_id = project_id_for_key(&orch, "cairn").await;
    let parent_id = add_thread(&orch, &project_id, "dispatch-parent", None).await;
    let child_id = add_thread(&orch, &project_id, "dispatch-child", None).await;
    orch.db
        .local
        .execute(
            "UPDATE threads SET parent_thread_id = ?1 WHERE id = ?2",
            (parent_id.as_str(), child_id.as_str()),
        )
        .await
        .unwrap();

    let parent = "cairn://p/cairn/t/dispatch-parent";
    let child = "cairn://p/cairn/t/dispatch-parent/dispatch-child";
    let (_, _, thread_sender) =
        seed_thread_session_run(&orch, &project_id, "dispatch-sender").await;
    for (home, thread_id) in [(parent, parent_id), (child, child_id)] {
        for target in [home.to_owned(), format!("{home}/messages")] {
            let content = format!("message to {target}");
            let mut item = change_item(
                &target,
                ChangeMode::Append,
                Some(serde_json::json!({
                    "content": content,
                    "urgency": "queue",
                    "cc": [format!("cairn://p/cairn/{number}/1/builder")],
                })),
            );
            let (_, failures) =
                normalize_resource_payloads(&orch, &request(), std::slice::from_mut(&mut item))
                    .await;
            assert!(
                failures.is_empty(),
                "{}",
                failures.first().map(|f| f.error.as_str()).unwrap_or("")
            );
            apply_as_run(&orch, &item, &thread_sender).await.unwrap();

            let urgency = orch
                .db
                .local
                .query_opt_text(
                    "SELECT urgency FROM messages WHERE content = ?1 AND sender_run_id = ?2",
                    (content.clone(), thread_sender.clone()),
                )
                .await
                .unwrap();
            assert_eq!(urgency.as_deref(), Some("queue"), "{target}");
            let job = cairn_core::threads::ensure_thread_session(&orch.db.local, &thread_id)
                .await
                .unwrap();
            assert_eq!(
                recipients_of(&orch, &content).await,
                vec![job, cc_job.clone()],
                "{target}"
            );
        }
        let read = read_as(&orch, Some(&sender_run), home).await;
        let action = read
            .lines()
            .find(|line| line.contains("append thread message"))
            .unwrap_or_else(|| panic!("missing append affordance: {read}"));
        for key in ["content", "urgency", "escalate", "cc"] {
            assert!(action.contains(&format!("`{key}(")), "{action}");
        }
    }

    let mut unknown = change_item(
        parent,
        ChangeMode::Append,
        Some(serde_json::json!({"content":"refused", "banana":true})),
    );
    let (_, failures) =
        normalize_resource_payloads(&orch, &request(), std::slice::from_mut(&mut unknown)).await;
    let error = &failures[0].error;
    assert!(
        error.contains("Accepted keys:") && error.contains("banana"),
        "{error}"
    );
    for key in ["content", "urgency", "escalate", "cc"] {
        assert!(
            error
                .split("Accepted keys:")
                .nth(1)
                .unwrap()
                .split('.')
                .next()
                .unwrap()
                .contains(key),
            "{error}"
        );
    }

    let mut comment = change_item(
        &format!("cairn://p/cairn/{number}"),
        ChangeMode::Append,
        Some(serde_json::json!({"content":"not a comment", "urgency":"queue"})),
    );
    let (_, failures) =
        normalize_resource_payloads(&orch, &request(), std::slice::from_mut(&mut comment)).await;
    assert!(
        failures[0].error.contains("/messages"),
        "{}",
        failures[0].error
    );
    let error = apply(&orch, &comment).await.unwrap_err().error;
    assert!(error.contains("/messages"), "{error}");
}

#[tokio::test]
async fn a_node_message_append_takes_escalate_and_cc() {
    let orch = seeded_orch().await;
    let (number, node_job, _) = seed_running_node(&orch).await;
    seed_running_task(&orch).await;
    let node = format!("cairn://p/cairn/{number}/1/builder");
    apply(
        &orch,
        &change_item(
            &node,
            ChangeMode::Append,
            Some(serde_json::json!({
                "content": "look now",
                "escalate": true,
                "cc": [format!("{node}/task/fix-carrier")],
            })),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        recipients_of(&orch, "look now").await,
        vec![node_job, "task-fix".to_string()]
    );
    let urgency = orch
        .db
        .local
        .query_opt_text(
            "SELECT urgency FROM messages WHERE content = 'look now'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(urgency.as_deref(), Some("interrupt"));
}

#[tokio::test]
async fn a_node_append_without_content_is_refused_naming_the_message_action_first() {
    let orch = seeded_orch().await;
    let (number, _, _) = seed_running_node(&orch).await;
    let refusal = apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}/1/builder"),
            ChangeMode::Append,
            Some(serde_json::json!({"action": "stop"})),
        ),
    )
    .await
    .unwrap_err()
    .error;
    let message = refusal.find("'send direct message'").expect(&refusal);
    let example = refusal
        .find("mode:\"append\",payload:{content:")
        .expect(&refusal);
    let stop = refusal.find("stop a running node").expect(&refusal);
    let placement = refusal
        .find("set or clear the node's placement default")
        .expect(&refusal);
    assert!(
        message < example && example < stop && stop < placement,
        "{refusal}"
    );
}

#[tokio::test]
async fn a_content_append_to_issue_comments_adds_the_comment() {
    let orch = seeded_orch().await;
    let (issue_id, number) = seed_issue(&orch).await;
    let summary = apply(
        &orch,
        &change_item(
            &format!("cairn://p/cairn/{number}/comments"),
            ChangeMode::Append,
            Some(serde_json::json!({"content": "via the collection"})),
        ),
    )
    .await
    .unwrap();
    let listed = comments::list(&orch.db.local, &issue_id).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].content, "via the collection");
    assert_eq!(summary.matches("Adjusted:").count(), 1, "{summary}");
    assert!(
        summary.contains(&format!("`cairn://p/cairn/{number}`")),
        "{summary}"
    );
}

#[tokio::test]
async fn success_criteria_ride_the_issue_write_and_freeze_at_merge() {
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let project_id = issue_by_number(&orch, 1).await.project_id;
    let (thread_id, _, _) = seed_thread_session_run(&orch, &project_id, "harness").await;
    for name in ["harness.write-refused", "harness.write-refusals"] {
        let metric = cairn_db::storage::metrics::NewMetric {
            project_id: project_id.clone(),
            name: name.into(),
            owner_thread_id: thread_id.clone(),
            owner_name: "harness".into(),
            source: cairn_db::storage::metrics::SourceKind::Push,
            sql: None,
            cadence_seconds: None,
            unit: None,
            description: None,
            validation_issue_uri: None,
            validation: cairn_db::storage::metrics::Validation::Validated,
            alert: None,
            created_by: "test".into(),
        };
        orch.db
            .local
            .exclusive(move |conn| {
                let metric = metric.clone();
                Box::pin(async move {
                    cairn_db::storage::metrics::insert_metric_conn(conn, &metric, 1).await
                })
            })
            .await
            .expect("write metric fixture")
            .expect("insert metric fixture");
    }

    let unknown = apply_as_run(
        &orch,
        &change_item(
            "cairn://p/cairn/issues",
            ChangeMode::Append,
            Some(serde_json::json!({
                "title": "Unfiled",
                "success": {"metric": "harness.write-refusd", "comparison": "<=", "threshold": 0, "within": "14d"},
            })),
        ),
        &run_id,
    ).await.unwrap_err();
    let error = format!("{unknown:?}");
    assert!(
        error.contains("success.metric") && error.contains("harness.write-refusd"),
        "{error}"
    );
    assert!(
        error.contains("nearest metric names: `harness.write-refused`"),
        "{error}"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM issues", ())
            .await
            .unwrap(),
        Some(1)
    );

    let summary = apply_as_run(
        &orch,
        &change_item(
            "cairn://p/cairn/issues",
            ChangeMode::Append,
            Some(serde_json::json!({
                "title": "Refusals go to zero",
                "criteria": [
                    "Check that refusals go to zero.",
                    {"metric": "harness.write-refused", "op": "<=", "threshold": 0, "within": "14d"},
                    "Record the observation."
                ],
            })),
        ),
        &run_id,
    )
    .await
    .unwrap();
    assert!(
        summary.contains("Adjusted: criteria → success; success[1].op → success[1].comparison"),
        "{summary}"
    );
    assert!(
        summary.contains("Filed the criterion: harness.write-refused <= 0 within 14d from live"),
        "{summary}"
    );
    assert!(summary.contains("kept in the description"), "{summary}");
    assert_eq!(
        issue_by_number(&orch, 2).await.description,
        "## Success criteria\n\nCheck that refusals go to zero.\n\nRecord the observation."
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM issue_criteria", ())
            .await
            .unwrap(),
        Some(1)
    );
    let rendered = crate::issue::read_issue_with_sections(
        &orch.db.local,
        &orch.db.local,
        &orch.db.all_dbs().await,
        "cairn",
        2,
        String::new(),
    )
    .await
    .unwrap();
    assert!(
        rendered
            .contains("## Success criteria\n\n- harness.write-refused <= 0 within 14d from live"),
        "{rendered}"
    );

    let both = apply(
        &orch,
        &change_item(
            "cairn://p/cairn/2",
            ChangeMode::Patch,
            Some(serde_json::json!({"success": [], "success_criteria": []})),
        ),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{both:?}").contains("give `success` alone"),
        "{both:?}"
    );

    apply(
        &orch,
        &change_item(
            "cairn://p/cairn/2",
            ChangeMode::Patch,
            Some(serde_json::json!({"status": "merged"})),
        ),
    )
    .await
    .unwrap();
    let late = apply(
        &orch,
        &change_item(
            "cairn://p/cairn/2",
            ChangeMode::Patch,
            Some(serde_json::json!({"success": [{"metric": "harness.write-refused", "threshold": 1}]})),
        ),
    )
    .await
    .unwrap_err();
    assert!(format!("{late:?}").contains("froze at merge"), "{late:?}");
    let rendered = crate::issue::read_issue_with_sections(
        &orch.db.local,
        &orch.db.local,
        &orch.db.all_dbs().await,
        "cairn",
        2,
        String::new(),
    )
    .await
    .unwrap();
    assert!(
        rendered.contains("harness.write-refused <= 0 within 14d from live"),
        "{rendered}"
    );
}

#[tokio::test]
async fn success_prose_is_filed_and_patched_without_criterion_rows() {
    const PROSE: &str = "No orch code path spawns a toolchain probe to plan checks; the expected runtime used for verdict reuse comes from the executor that will answer.";
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let summary = apply_as_run(
        &orch,
        &change_item(
            "cairn://p/cairn/issues",
            ChangeMode::Append,
            Some(serde_json::json!({
                "title": "Plan checks without probing",
                "description": "The current plan can probe a toolchain.",
                "success_criteria": PROSE,
            })),
        ),
        &run_id,
    )
    .await
    .unwrap();
    let notes: Vec<_> = summary
        .lines()
        .filter(|line| line.starts_with("Adjusted:"))
        .collect();
    assert_eq!(notes.len(), 1, "{summary}");
    for part in [
        "kept in the description",
        "does not judge prose",
        "success:[{metric, comparison, threshold, within}]",
        "cairn://p/cairn/metrics",
    ] {
        assert!(notes[0].contains(part), "{summary}");
    }
    let description =
        format!("The current plan can probe a toolchain.\n\n## Success criteria\n\n{PROSE}");
    assert_eq!(issue_by_number(&orch, 2).await.description, description);
    let patch = change_item(
        "cairn://p/cairn/2",
        ChangeMode::Patch,
        Some(serde_json::json!({"success": "Keep the reply actionable."})),
    );
    for _ in 0..2 {
        let summary = apply(&orch, &patch).await.unwrap();
        assert!(summary.contains("kept in the description"), "{summary}");
        assert_eq!(
            issue_by_number(&orch, 2).await.description,
            format!("{description}\n\n## Success criteria\n\nKeep the reply actionable.")
        );
    }
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM issue_criteria", ())
            .await
            .unwrap(),
        Some(0)
    );
}

#[cfg(test)]
#[tokio::test]
async fn fixed_by_is_a_standalone_operator_or_owner_patch() {
    let orch = seeded_orch().await;
    let (incident, number) = seed_issue(&orch).await;
    let project = project_id_for_key(&orch, "cairn").await;
    let fix = number + 1;
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('fix-issue','{project}',{fix},'Fix','active',1,1);
             INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
               VALUES('{project}','fp',1,'rust-tests:linux','sig','no-verdict','{incident}',1);"
        ))
        .await
        .unwrap();
    let target = format!("cairn://p/cairn/{number}");
    let item = |payload| change_item(&target, ChangeMode::Patch, Some(payload));
    let alone = apply(
        &orch,
        &item(serde_json::json!({"fixedBy": [fix.to_string()], "title": "x"})),
    )
    .await
    .unwrap_err();
    assert!(format!("{alone:?}").contains("sent alone"), "{alone:?}");
    let refused = apply(
        &orch,
        &item(serde_json::json!({"fixedBy": [fix.to_string()]})),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{refused:?}").contains("only the operator links a fix"),
        "{refused:?}"
    );
    let operator = McpCallbackRequest {
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        ..request()
    };
    let applied = dispatch_resource_change(
        &orch,
        &operator,
        0,
        &item(serde_json::json!({"fixed_by": [format!("cairn/{fix}")]})),
        false,
    )
    .await
    .unwrap()
    .summary;
    assert!(
        applied.contains(&format!("Linked cairn/{fix} as fixing cairn/{number}")),
        "{applied}"
    );
    let active = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM main_incident_fixes WHERE cleared_at IS NULL",
            (),
            |row| cairn_core_base::storage::RowExt::i64(row, 0),
        )
        .await
        .unwrap();
    assert_eq!(active, 1);
}

#[cfg(test)]
#[tokio::test]
async fn scratch_resource_reads_synced_bytes_without_opening_or_scheduling() {
    use cairn_common::executor_protocol::ScratchBlob;
    use cairn_common::read::BodyFormat;
    use cairn_core::internal::node_scratch::owner;
    use cairn_core_base::node_scratch::{merge::Tree, store};
    use serde_json::json;

    let orch = seeded_orch().await;
    let (number, job_id, run_id) = seed_running_node(&orch).await;
    let db = &orch.db.local;
    let scratch_owner = owner::owner_for_job(db, &job_id).await.unwrap().unwrap();
    let issue_id = scratch_owner.issue_id.as_deref().unwrap();
    let (_, _, peer_run) =
        seed_thread_session_run(&orch, &scratch_owner.project_id, "reader").await;
    let root = format!("cairn://p/cairn/{number}/1/builder/scratch");
    let read_as = |uri: String, run: String| {
        let orch = &orch;
        async move {
            let mut request = request();
            request.run_id = Some(run);
            request.origin = None;
            crate::read::produce_cairn_resource(orch, &request, &uri).await
        }
    };
    let initial = read_as(root.clone(), run_id.clone()).await.content;
    assert!(
        initial.contains("No scratch has been opened yet"),
        "{initial}"
    );
    assert!(initial.contains("0 B /"), "{initial}");
    assert!(initial.contains("last synced head"), "{initial}");
    assert!(owner::open_by_uri(db, &scratch_owner.uri)
        .await
        .unwrap()
        .is_none());
    let missing = read_as(format!("{root}/missing"), run_id.clone())
        .await
        .content;
    assert!(
        missing.contains("not found") && missing.contains("until it syncs"),
        "{missing}"
    );

    let scratch = owner::open_addressed(&orch, db, &scratch_owner)
        .await
        .unwrap();
    let empty = read_as(root.clone(), peer_run.clone()).await.content;
    assert!(empty.contains("Scratch is open and empty"), "{empty}");

    let repo = store::open(&orch.config_dir, &scratch.project_id, &scratch.id).unwrap();
    let mut tree = Tree::new();
    let text = b"first\nneedle-one\nneedle-two\nlast\n";
    let fixture: [(&[u8], &[u8], u32, bool); 6] = [
        (b"dir/raw-\xff", b"raw", 0o100644, false),
        (b"dir/log.txt", text, 0o100755, false),
        (b"secret", b"do not disclose", 0o100644, true),
        (b"link", b"../../outside", 0o120000, false),
        (b"binary", b"\0\xff", 0o100644, false),
        (b"image.png", b"\x89PNG\r\n\x1a\n", 0o100644, false),
    ];
    for (path, bytes, mode, private) in fixture {
        tree.insert(
            path.to_vec(),
            ScratchBlob {
                oid: store::write_blob(&repo, bytes).unwrap(),
                mode,
                size: bytes.len() as u64,
                private,
            },
        );
    }
    let size: u64 = tree.values().map(|entry| entry.size).sum();
    let head = store::commit(&repo, &tree).unwrap();
    assert!(
        owner::advance_head(db, &scratch.id, None, &head, size, size, "test")
            .await
            .unwrap()
    );

    let listing = read_as(root.clone(), peer_run.clone()).await.content;
    assert!(
        listing.contains("private (0600)") && listing.contains("symlink"),
        "{listing}"
    );
    assert!(
        listing.contains("reachable only through `$TMPDIR`"),
        "{listing}"
    );
    assert!(
        listing.contains(&format!("{size} B /")) && listing.contains("head sequence 1"),
        "{listing}"
    );
    let subdir = read_as(format!("{root}/dir"), peer_run.clone())
        .await
        .content;
    assert!(
        subdir.contains("raw-") && !subdir.contains("secret"),
        "{subdir}"
    );
    let secret = read_as(format!("{root}/secret"), peer_run.clone())
        .await
        .content;
    assert!(
        secret.contains("access refused") && !secret.contains("do not disclose"),
        "{secret}"
    );
    assert_eq!(
        read_as(format!("{root}/secret"), run_id.clone())
            .await
            .content,
        "do not disclose"
    );
    let mut operator = request();
    operator.origin = Some(cairn_common::protocol::DispatchOrigin::DesktopOperator);
    let private_uri = format!("{root}/secret");
    assert_eq!(
        crate::read::produce_cairn_resource(&orch, &operator, &private_uri)
            .await
            .content,
        "do not disclose"
    );
    let unauthenticated =
        crate::read::produce_cairn_resource(&orch, &request(), &private_uri).await;
    assert!(unauthenticated.failed && !unauthenticated.content.contains("do not disclose"));
    let link = read_as(format!("{root}/link"), peer_run.clone())
        .await
        .content;
    assert!(
        link.contains("../../outside") && link.contains("not followed"),
        "{link}"
    );
    let binary = read_as(format!("{root}/binary"), peer_run.clone())
        .await
        .content;
    assert!(
        binary.contains("2 B")
            && binary.contains("application/octet-stream")
            && binary.contains("digest"),
        "{binary}"
    );
    let image = read_as(format!("{root}/image.png"), peer_run.clone()).await;
    assert_eq!(image.body_format, BodyFormat::Image);
    assert_eq!(image.images.len(), 1);
    assert_eq!(image.images[0].uri, None);
    assert_eq!(image.content, "");
    let window = read_as(
        format!("{root}/dir/log.txt?offset=1&limit=1"),
        peer_run.clone(),
    )
    .await;
    assert_eq!(window.offset, Some(1));
    assert_eq!(window.limit, Some(1));
    let grep = read_as(format!("{root}/dir/log.txt?grep=needle"), peer_run.clone())
        .await
        .content;
    assert!(
        grep.contains("needle-one") && grep.contains("needle-two") && !grep.contains("first"),
        "{grep}"
    );

    let edit = change_item(
        &format!("{root}/secret"),
        ChangeMode::Append,
        Some(json!({"content":"!"})),
    );
    let denial = apply_as_run(&orch, &edit, &peer_run).await.unwrap_err();
    assert!(format!("{denial:?}").contains("Scratch write refused"));
    apply_as_run(&orch, &edit, &run_id).await.unwrap();
    assert_eq!(
        read_as(format!("{root}/secret"), run_id.clone())
            .await
            .content,
        "do not disclose!"
    );
    let secret = read_as(format!("{root}/secret"), peer_run.clone())
        .await
        .content;
    assert!(secret.contains("access refused"), "{secret}");

    let thread_file = "cairn://p/cairn/t/reader/scratch/notes/log";
    let thread_create = change_item(
        thread_file,
        ChangeMode::Create,
        Some(json!({"content":"QQ==","encoding":"base64"})),
    );
    apply_as_run(&orch, &thread_create, &peer_run)
        .await
        .unwrap();
    let a = change_item(
        thread_file,
        ChangeMode::Append,
        Some(json!({"content":"b"})),
    );
    let b = change_item(
        thread_file,
        ChangeMode::Append,
        Some(json!({"content":"c"})),
    );
    let (a, b) = tokio::join!(
        apply_as_run(&orch, &a, &peer_run),
        apply_as_run(&orch, &b, &peer_run)
    );
    a.unwrap();
    b.unwrap();
    let appended = read_as(thread_file.into(), run_id.clone()).await.content;
    assert!(matches!(appended.as_str(), "Abc" | "Acb"), "{appended}");
    for (mode, payload) in [
        (ChangeMode::Replace, json!({"content":"before before"})),
        (
            ChangeMode::Patch,
            json!({"old_string":"before","new_string":"after","replace_all":true}),
        ),
    ] {
        apply_as_run(
            &orch,
            &change_item(thread_file, mode, Some(payload)),
            &peer_run,
        )
        .await
        .unwrap();
    }
    assert_eq!(
        read_as(thread_file.into(), run_id.clone()).await.content,
        "after after"
    );
    for path in [
        "cairn://p/cairn/t/reader/scratch",
        "cairn://p/cairn/t/reader/scratch/notes",
    ] {
        apply_as_run(
            &orch,
            &change_item(path, ChangeMode::Delete, None),
            &peer_run,
        )
        .await
        .unwrap_err();
    }
    apply_as_run(
        &orch,
        &change_item(thread_file, ChangeMode::Delete, None),
        &peer_run,
    )
    .await
    .unwrap();
    assert!(read_as(thread_file.into(), peer_run.clone())
        .await
        .content
        .contains("not found"));

    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
         VALUES ('other-p','default','Other','other','/tmp/other-repo',1,1);
         INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
         VALUES ('other-t','other-p','thread','active','none',1,1);",
    )
    .await
    .unwrap();
    let other = read_as("cairn://p/other/t/thread/scratch".into(), peer_run.clone())
        .await
        .content;
    assert!(
        other.contains("refused") && other.contains("across projects"),
        "{other}"
    );
    db.execute(
        "UPDATE threads SET status='closed' WHERE project_id=?1 AND name='reader'",
        (scratch_owner.project_id.as_str(),),
    )
    .await
    .unwrap();
    let thread_closed = read_as(thread_file.into(), run_id.clone()).await.content;
    assert!(
        thread_closed.contains("closed with its owner"),
        "{thread_closed}"
    );
    let denied = apply_as_run(&orch, &thread_create, &peer_run)
        .await
        .unwrap_err();
    assert!(format!("{denied:?}").contains("closed with its owner"));

    db.execute("UPDATE issues SET status='closed' WHERE id=?1", (issue_id,))
        .await
        .unwrap();
    let closed = read_as(root.clone(), run_id.clone()).await.content;
    assert!(closed.contains("closed with its owner"), "{closed}");
    let closed_file = read_as(format!("{root}/secret"), run_id.clone())
        .await
        .content;
    assert!(
        closed_file.contains("closed with its owner"),
        "{closed_file}"
    );
    let denial = apply_as_run(&orch, &edit, &run_id).await.unwrap_err();
    assert!(format!("{denial:?}").contains("closed with its owner"));
    db.execute(
        "UPDATE issues SET status='active',resolution_generation=resolution_generation+1 WHERE id=?1",
        (issue_id,),
    ).await.unwrap();
    let reopened = read_as(root, run_id).await.content;
    assert!(
        reopened.contains("No scratch has been opened yet") && !reopened.contains("secret"),
        "{reopened}"
    );
}

#[tokio::test]
async fn live_wake_writes_wait_latch_deliver_and_cancel_across_reopen() {
    use cairn_attention::wakes::measures;
    use cairn_attention::wakes::rebuild::{Containment, RunnerBoot};
    use cairn_core::internal::orchestrator::wakes::{self, live};
    use serde_json::json;

    use cairn_core_base::storage::RowExt;

    const LANDING: &str = "1111111111111111111111111111111111111111";
    const BOOTED: i64 = 1_800_000_000;
    const LONG_SOAK: i64 = 14 * 24 * 60 * 60;

    struct Ancestry;
    impl Containment for Ancestry {
        fn contains<'a>(
            &'a self,
            project: &'a str,
            target: &'a str,
            boot: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<bool, String>> {
            Box::pin(async move {
                assert_eq!(project, "cairn");
                assert_eq!(target, LANDING);
                Ok(boot == "contains-landing")
            })
        }
    }

    async fn reopen(orch: Orchestrator) -> Orchestrator {
        let path = orch.db.local.path().to_owned();
        drop(orch);
        let local = Arc::new(LocalDb::open(path).await.unwrap());
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        OrchestratorBuilder::new(
            Arc::new(DbState::new(local, search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::test_support::test_surface_ports(),
        )
        .build()
    }

    fn boot(stamp: &str, booted_at: i64) -> RunnerBoot {
        RunnerBoot {
            booted_at,
            version: "test".into(),
            build_id: "test".into(),
            source_commit: Some(stamp.into()),
            build_change: None,
        }
    }

    let orch = seeded_orch().await;
    let (target, _, number) = seed_checks_node(&orch, true).await;
    let issue = format!("cairn://p/cairn/{number}");
    let schedule_payload = |target_issue: &str, delay: &str, reason: &str| json!({"schedule": {"starts":"live", "contains":target_issue, "in":delay, "reason":reason}});
    for payload in [
        schedule_payload(&issue, "15m", "soaked reminder"),
        json!({"measure": {"starts":"live", "issue":issue, "in":"14d",
                           "sql":"SELECT 654321 AS live_sample", "reason":"soaked measurement"}}),
    ] {
        apply(
            &orch,
            &change_item(&target, ChangeMode::Append, Some(payload)),
        )
        .await
        .unwrap();
    }
    let invalid = json!({"schedule": {"starts":"live", "contains":issue, "in":"0s", "every":"1h", "reason":"not recurring"}});
    assert!(apply(
        &orch,
        &change_item(&target, ChangeMode::Append, Some(invalid))
    )
    .await
    .is_err());

    let orch = reopen(orch).await;
    let db = &orch.db.local;
    let waiting = crate::node::render_job_wakes(db, "test", &target, "job-checks")
        .await
        .unwrap();
    assert_eq!(
        waiting
            .matches("waiting for a live build containing")
            .count(),
        2
    );

    let qualifying = boot("contains-landing", BOOTED);
    live::settle_pending(&orch, Some(&qualifying), &Ancestry)
        .await
        .unwrap();
    assert_eq!(measures::next_measure_due(db).await.unwrap(), None);
    assert!(!measures::fire_due_measures(
        &cairn_core::attention_host::measurements(&orch),
        BOOTED + LONG_SOAK * 2
    )
    .await
    .unwrap());
    assert!(wakes::load_active_wake_schedules(db)
        .await
        .unwrap()
        .iter()
        .all(|row| row.due_at(BOOTED + LONG_SOAK * 2).is_none()));

    db.execute_script(format!(
        "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                    target_branch, status, opened_at, updated_at, merged_commit, merged_at)
         SELECT 'live-mr', id, project_id, issue_id, 'Live wake', 'agent/test', 'main',
                'merged', 1, 5, '{LANDING}', 5 FROM jobs WHERE id='job-checks';"
    )).await.unwrap();
    db.write(|conn| {
        Box::pin(async move {
            let job =
                cairn_core::threads::ensure_thread_session_conn(conn, "t-checks", None).await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
             SELECT 'live-wake-run', project_id, id, 'live', 2, 2 FROM jobs WHERE id=?1",
                cairn_db::turso::params![job.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                                   created_at, updated_at)
                 SELECT 'live-wake-turn', current_session_id, 'live-wake-run', id, 1, 'running',
                        'initial', 2, 2 FROM jobs WHERE id=?1",
                cairn_db::turso::params![job.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    let old_boot = boot("too-old", BOOTED - LONG_SOAK * 2);
    live::settle_pending(&orch, Some(&old_boot), &Ancestry)
        .await
        .unwrap();
    assert_eq!(measures::next_measure_due(db).await.unwrap(), None);
    assert!(wakes::load_active_wake_schedules(db)
        .await
        .unwrap()
        .iter()
        .all(|row| row.due_at(BOOTED + LONG_SOAK * 2).is_none()));
    live::settle_pending(&orch, Some(&qualifying), &Ancestry)
        .await
        .unwrap();

    let orch = reopen(orch).await;
    let db = &orch.db.local;
    let newer_boot = boot("contains-landing", BOOTED + 60);
    live::settle_pending(&orch, Some(&newer_boot), &Ancestry)
        .await
        .unwrap();
    let schedule = wakes::load_active_wake_schedules(db)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(schedule.live_at, Some(BOOTED));
    assert_eq!(schedule.due_at(BOOTED + 899), None);
    assert_eq!(schedule.due_at(BOOTED + 900), Some(BOOTED + 900));
    assert!(wakes::fire_wake_schedule(&orch, &schedule, BOOTED + 900)
        .await
        .unwrap());
    assert_eq!(
        measures::next_measure_due(db).await.unwrap(),
        Some(BOOTED + LONG_SOAK)
    );
    assert!(!measures::fire_due_measures(
        &cairn_core::attention_host::measurements(&orch),
        BOOTED + LONG_SOAK - 1
    )
    .await
    .unwrap());
    measures::fire_due_measures(
        &cairn_core::attention_host::measurements(&orch),
        BOOTED + LONG_SOAK,
    )
    .await
    .unwrap();
    let measured = measures::list_wake_measures(db, "t-checks").await.unwrap();
    assert_eq!(measured.len(), 1);
    assert_eq!(measured[0].outcome.as_deref(), Some("rows"));
    assert_eq!(measured[0].fired_at, Some(BOOTED + LONG_SOAK));

    apply(
        &orch,
        &change_item(
            &target,
            ChangeMode::Append,
            Some(schedule_payload(&issue, "0s", "already live reminder")),
        ),
    )
    .await
    .unwrap();
    let project_id = db
        .query_opt_text("SELECT project_id FROM jobs WHERE id='job-checks'", ())
        .await
        .unwrap()
        .unwrap();
    let (closed_id, closed_number) = add_issue(&orch, &project_id, "Cancelled live target").await;
    let closed_uri = format!("cairn://p/cairn/{closed_number}");
    for payload in [
        schedule_payload(&closed_uri, "0s", "cancelled reminder"),
        json!({"measure": {"starts":"live", "contains":closed_uri, "in":"0s",
                           "sql":"SELECT 987654 AS cancelled_sample", "reason":"cancelled measurement"}}),
    ] {
        apply(
            &orch,
            &change_item(&target, ChangeMode::Append, Some(payload)),
        )
        .await
        .unwrap();
    }
    db.execute(
        "UPDATE issues SET status='closed' WHERE id=?1",
        (closed_id,),
    )
    .await
    .unwrap();
    for _ in 0..2 {
        live::settle_pending(&orch, Some(&newer_boot), &Ancestry)
            .await
            .unwrap();
    }
    let schedule = wakes::load_active_wake_schedules(db)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(schedule.due_at(BOOTED + 61), Some(BOOTED + 60));
    assert!(wakes::fire_wake_schedule(&orch, &schedule, BOOTED + 61)
        .await
        .unwrap());
    assert!(wakes::load_active_wake_schedules(db)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(measures::next_measure_due(db).await.unwrap(), None);
    let reports = db
        .query_all(
            "SELECT m.content FROM messages m JOIN message_recipients r ON r.message_id=m.id
         JOIN jobs j ON j.id=r.recipient_job_id WHERE j.thread_id='t-checks'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    for expected in [
        "soaked reminder",
        "654321",
        "already live reminder",
        "cancelled reminder",
        "cancelled measurement",
    ] {
        assert_eq!(
            reports
                .iter()
                .filter(|report| report.contains(expected))
                .count(),
            1,
            "{expected}: {reports:?}"
        );
    }
    assert_eq!(
        reports
            .iter()
            .filter(|report| report.contains("resolved without merging"))
            .count(),
        2
    );
}
