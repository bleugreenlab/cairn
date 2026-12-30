use cairn_common::requests::RequestOutbox;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::messages::queued::DeliveryUrgency;
use cairn_core::operator_requests::delivery::*;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::storage::requests;
use cairn_session::transcripts::stream_store::testing::{count_one, insert_run, test_db};
use serde_json::json;
use std::sync::Arc;

fn orchestrator_for_delivery(db: Arc<LocalDb>) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(cairn_core_base::db::DbState::new(
        db,
        Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search.db")).unwrap(),
        ),
    ));
    Orchestrator::builder(
        state,
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

#[tokio::test]
async fn request_outbox_retries_unreadable_reference_and_replays_committed_sink_after_boot() {
    let (_temp, db) = test_db().await;
    insert_run(&db, "run-1").await;
    db.execute_script(
            "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('delivery-card','default','rebuild','open',1,1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
             VALUES('request-1','default','rebuild','install','delivery-card','open',1,1);
             INSERT INTO request_outbox(id,request_id,kind,payload_json,created_at,destination)
             VALUES('card','request-1','reference','{\"run_id\":\"run-1\"}',1,'cairn://p/proj/1'),
                   ('unreadable','request-1','reference','{\"run_id\":\"future-run\"}',1,'cairn://p/proj/1'),
                   ('change','request-1','changed','{}',1,NULL);"
        ).await.unwrap();
    let orch = orchestrator_for_delivery(db.clone());
    assert_eq!(drain_once(&orch).await.unwrap(), 2);
    assert_eq!(requests::pending_outbox(&db, 200).await.unwrap().len(), 1);
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM request_outbox WHERE id=?1 AND last_error IS NOT NULL",
            "unreadable"
        )
        .await,
        1
    );
    db.execute(
        "UPDATE request_outbox SET delivered_at=NULL WHERE id='card'",
        (),
    )
    .await
    .unwrap();
    insert_run(&db, "future-run").await;
    let reopened = Arc::new(LocalDb::open(db.path()).await.unwrap());
    let boot = orchestrator_for_delivery(reopened);
    assert_eq!(drain_once(&boot).await.unwrap(), 2);
    assert!(requests::pending_outbox(&db, 200).await.unwrap().is_empty());
    assert_eq!(
        count_one(&db, "SELECT COUNT(*) FROM events WHERE run_id=?1", "run-1").await,
        1
    );
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM events WHERE run_id=?1",
            "future-run"
        )
        .await,
        1
    );
}

async fn file_watch_fixture(
    db: &LocalDb,
    fixture: &str,
    origin: &str,
) -> cairn_common::requests::OperatorRequest {
    use cairn_common::{
        identity::PrincipalRef,
        requests::{RequestContribution, RequestKind},
    };
    requests::file_request(
        db,
        &requests::NormalizedRequest {
            workspace_id: "default".into(),
            kind: RequestKind::FencedCommand,
            target: Some("COMMAND_CANARY".into()),
            target_identity: fixture.into(),
            coalescing_key: Some(fixture.into()),
            contribution: RequestContribution {
                id: String::new(),
                request_id: String::new(),
                origin_uri: origin.into(),
                run_id: "filer-run".into(),
                principal: PrincipalRef::Agent {
                    node: format!("{origin}/1/builder"),
                    run_id: Some("filer-run".into()),
                },
                wake_destination: format!("{origin}/1/builder"),
                owner_uri: "cairn://p/proj/99".into(),
                answered_by_call: false,
                rationale: "RATIONALE_CANARY".into(),
                waiting: vec![],
                requirements: Default::default(),
                minimum_target: None,
                normalized_target: json!({}),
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

async fn withdraw_watch_fixture(
    db: &LocalDb,
    request: &cairn_common::requests::OperatorRequest,
    origin: &str,
    at: i64,
) -> cairn_common::requests::OperatorRequest {
    let agent = cairn_core_base::run_context::AuthenticatedAgent {
        home: format!("{origin}/1/builder"),
        run_id: "filer-run".into(),
        job_id: "filer-job".into(),
    };
    let (principal, appearance) = agent.appearance(at * 1000).unwrap();
    requests::withdraw_selected_request(
        db,
        &request.id,
        requests::WithdrawalSelection {
            origin: origin.into(),
            contribution_ids: request
                .requesters
                .iter()
                .filter(|c| c.active && c.request_id == request.id && c.origin_uri == origin)
                .map(|c| c.id.clone())
                .collect(),
            attribution: cairn_common::requests::RequestWithdrawal::new(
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
    .unwrap()
}

#[tokio::test]
async fn request_settlement_restarts_before_delivery_and_after_sink_commit() {
    let (_temp, db) = test_db().await;
    insert_run(&db, "filer-run").await;
    db.execute_script(
        "INSERT INTO jobs(id,project_id,issue_id,node_name,status,created_at,updated_at)
             VALUES('watch-job','project-1','issue-1','watcher','running',1,1);",
    )
    .await
    .unwrap();

    let origin = "cairn://p/proj/99";
    let other = "cairn://p/proj/98";
    let armed = file_watch_fixture(&db, "armed", origin).await;
    let second_contribution = file_watch_fixture(&db, "armed", other).await;
    assert_eq!(armed.id, second_contribution.id);
    let immediate = file_watch_fixture(&db, "immediate", origin).await;
    let cancelled = file_watch_fixture(&db, "cancelled", origin).await;
    let pending = file_watch_fixture(&db, "pending", origin).await;

    let start_ms = chrono::Utc::now().timestamp_millis();
    for request in [&armed, &cancelled, &pending] {
        for _ in 0..2 {
            requests::subscribe_settlement(
                &db,
                "watch-job",
                &request.id,
                "agent",
                "fixture",
                start_ms,
            )
            .await
            .unwrap();
        }
    }
    requests::unsubscribe_settlement(&db, "watch-job", &cancelled.uri)
        .await
        .unwrap();
    let partial = withdraw_watch_fixture(&db, &second_contribution, other, 3).await;
    assert_eq!(partial.state, cairn_common::requests::RequestState::Open);
    assert!(!requests::pending_outbox(&db, 200)
        .await
        .unwrap()
        .iter()
        .any(|intent| intent.request_id == armed.id
            && intent.kind == requests::FACT_KIND_REQUEST_SETTLED));
    for request in [&armed, &immediate, &cancelled] {
        let current = requests::get_request(&db, &request.id)
            .await
            .unwrap()
            .unwrap();
        withdraw_watch_fixture(&db, &current, origin, 3).await;
    }
    requests::subscribe_settlement(
        &db,
        "watch-job",
        &immediate.id,
        "agent",
        "fixture",
        start_ms,
    )
    .await
    .unwrap();
    let filed = db
            .query_all(
                "SELECT occurred_at_ms, detail_json FROM runner_events WHERE kind='request_subscription_filed'",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
    assert_eq!(filed.len(), 4, "filing events before restart: {filed:?}");

    db.execute_batch(&format!(
        "CREATE TRIGGER fail_consumption BEFORE DELETE ON wake_subscriptions
             WHEN OLD.source_ref='{}' BEGIN SELECT RAISE(ABORT, 'fixture crash'); END;",
        armed.uri
    ))
    .await
    .unwrap();
    let boot = orchestrator_for_delivery(Arc::new(LocalDb::open(db.path()).await.unwrap()));
    drain_once(&boot).await.unwrap();
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM wake_subscriptions WHERE source_ref=?1",
            &armed.uri
        )
        .await,
        1
    );
    assert!(requests::pending_outbox(&db, 200)
        .await
        .unwrap()
        .iter()
        .any(|intent| intent.request_id == armed.id
            && intent.kind == requests::FACT_KIND_REQUEST_SETTLED));
    let expected = format!("Request settled: {} withdrawn", armed.uri);
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM messages WHERE content=?1",
            &expected
        )
        .await,
        1
    );
    db.execute_batch("DROP TRIGGER fail_consumption;")
        .await
        .unwrap();
    let boot = orchestrator_for_delivery(Arc::new(LocalDb::open(db.path()).await.unwrap()));
    drain_once(&boot).await.unwrap();
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM wake_subscriptions WHERE source_ref=?1",
            &armed.uri
        )
        .await,
        0
    );
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM messages WHERE content=?1",
            &expected
        )
        .await,
        1
    );

    requests::subscribe_settlement(&db, "watch-job", &armed.id, "agent", "fixture", start_ms)
        .await
        .unwrap();
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM wake_subscriptions WHERE source_ref=?1",
            &armed.uri
        )
        .await,
        0
    );
    let contents = db
        .query_all(
            "SELECT content FROM messages WHERE content LIKE ?1 ORDER BY content",
            ("Request settled:%",),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let mut expected = vec![
        expected,
        format!("Request settled: {} withdrawn", immediate.uri),
    ];
    expected.sort();
    assert_eq!(contents, expected);
    let cohort = db
        .query_one(
            r#"WITH filed AS (
  SELECT json_extract(detail_json, '$.subscription_id') AS subscription_id,
         json_extract(detail_json, '$.project_id') AS project_id
  FROM runner_events
  WHERE kind='request_subscription_filed' AND occurred_at_ms >= ?1 AND occurred_at_ms < ?2
)
SELECT COUNT(DISTINCT filed.subscription_id) AS filed,
       COUNT(DISTINCT CASE WHEN fire.id IS NOT NULL THEN filed.subscription_id END) AS fired
FROM filed
LEFT JOIN runner_events fire
  ON fire.id='request_subscription_fired:' || filed.subscription_id
 AND fire.occurred_at_ms < ?2
WHERE filed.project_id=?3"#,
            (
                start_ms,
                chrono::Utc::now().timestamp_millis() + 1_000,
                "project-1",
            ),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        cohort,
        (4, 2),
        "cancelled and still-pending watches count only as filings"
    );
}

#[test]
fn retained_notice_names_the_request_and_offers_withdrawal_only_before_send() {
    let act = cairn_common::requests::FencedCommandAct {
        executor_id: "local".into(),
        device_id: "device".into(),
        project_id: "project".into(),
        branch: "agent/x".into(),
        commit: "a".repeat(40),
        cwd: String::new(),
        command: format!("\n  bun run eval {}\nsecond line", "q".repeat(200)),
        timeout_ms: 1,
        node: "cairn://p/cairn/9033/1/builder".into(),
        declaration: None,
        sandbox: None,
    };
    let edge = requests::RunRequestResolutionEdge {
        generation: 1,
        resolution: requests::RunRequestResolution::Merged,
        at: 1,
    };
    let unsent = retained_notice("cairn://requests/285", &act, &edge, false);
    for expected in [
        "Run request cairn://requests/285",
        "its issue cairn://p/cairn/9033 was merged",
        "`bun run eval qqq",
        "withdraw:true",
    ] {
        assert!(unsent.contains(expected), "{unsent}");
    }
    assert!(!unsent.contains("second line"), "{unsent}");
    let excerpt = command_excerpt(&act.command);
    assert_eq!(excerpt.chars().count(), 161);
    assert!(excerpt.ends_with('…'));
    let sent = retained_notice("cairn://requests/285", &act, &edge, true);
    assert!(!sent.contains("withdraw:true"), "{sent}");
    assert!(sent.contains("can no longer be withdrawn"), "{sent}");
}

#[test]
fn request_wake_requires_canonical_nonempty_snapshots() {
    let mut wake = intent("wake");
    assert!(wake_content(&wake).is_err());
    wake.payload = json!({"requests":[]});
    assert!(wake_content(&wake).is_err());
    wake.payload = json!({"requests":[{"request_uri":"cairn://requests/r","state":"done"}]});
    assert!(wake_content(&wake)
        .unwrap()
        .contains("cairn://requests/r: done"));
    wake.payload =
        json!({"requests":[{"request_uri":"cairn://requests/r?outcome=done","state":"done"}]});
    assert!(wake_content(&wake).is_err());
}

fn intent(kind: &str) -> RequestOutbox {
    RequestOutbox {
        id: "stable-intent".into(),
        request_id: "request-1".into(),
        kind: kind.into(),
        destination: Some("cairn://p/proj/1".into()),
        payload: json!({"run_id":"run-1","state":"done"}),
        created_at: 123,
    }
}

#[tokio::test]
async fn request_reference_replay_after_sink_commit_persists_one_renderable_card() {
    use cairn_core::internal::agent_process::stream::TranscriptEvent;
    let (_temp, db) = test_db().await;
    insert_run(&db, "run-1").await;
    let event = reference_event(&intent("reference"), "run-1", "cairn://requests/1");
    let parsed: TranscriptEvent = serde_json::from_str(&event.data).unwrap();
    assert_eq!(parsed.event_type, "request_reference");
    let content: serde_json::Value =
        serde_json::from_str(parsed.content.as_deref().unwrap()).unwrap();
    assert_eq!(content["requestUri"], "cairn://requests/1");
    persist_reference(&db, event.clone()).await.unwrap();
    let reopened = Arc::new(LocalDb::open(db.path()).await.unwrap());
    persist_reference(&reopened, event.clone()).await.unwrap();
    assert_eq!(
        count_one(&db, "SELECT COUNT(*) FROM events WHERE run_id=?1", "run-1").await,
        1
    );
    let mut conflicting = event;
    conflicting.data = conflicting
        .data
        .replace("cairn://requests/1", "cairn://requests/2");
    assert!(persist_reference(&reopened, conflicting).await.is_err());
}

#[tokio::test]
async fn out_of_band_events_reach_an_open_sessions_next_forward_delta() {
    use cairn_db::storage::events::history::{EventFilter, HistoryReader};
    let (_temp, db) = test_db().await;
    insert_run(&db, "run-1").await;
    let orch = orchestrator_for_delivery(db.clone());
    let notice = |content: &str| {
        cairn_core::messages::transcript::insert_system_message_sync(
            &orch,
            "run-1",
            None,
            None,
            content,
            json!({"kind": "supply_hold_resolved"}),
        )
        .unwrap()
    };
    notice("before the chat opened");
    let mut reader = HistoryReader::new(&db);
    let cursor = reader
        .session_max_rowid("session-1")
        .await
        .unwrap()
        .expect("the open chat holds a position in its session");

    persist_reference(
        &db,
        reference_event(&intent("reference"), "run-1", "cairn://requests/1"),
    )
    .await
    .unwrap();
    notice("An account can serve this node again, so it resumes now.");

    let delta = reader
        .session_events_after("session-1", None, cursor, EventFilter::default())
        .await
        .unwrap();
    let types: Vec<&str> = delta
        .rows
        .iter()
        .map(|row| row.event.event_type.as_str())
        .collect();
    assert_eq!(types, ["request_reference", "system:message"]);
}

#[tokio::test]
async fn parentless_request_attention_is_durable_and_not_rearmed_by_ack_retry() {
    let (_temp, db) = test_db().await;
    insert_run(&db, "run-1").await;
    let uri = db.read(|conn| Box::pin(async move {
            let mut rows = conn.query("SELECT p.key,i.number FROM issues i JOIN projects p ON p.id=i.project_id WHERE i.id='issue-1'",()).await?;
            let row = rows.next().await?.unwrap();
            Ok(cairn_uri::build_issue_uri(&row.text(0)?, row.i64(1)? as i32))
        })).await.unwrap();
    deliver_issue_notice(&db, &uri, "one", "Request completed", 1, true)
        .await
        .unwrap();
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM messages WHERE id=?1",
            "operator-request:one"
        )
        .await,
        1
    );
    db.execute("UPDATE issues SET attention='none' WHERE id='issue-1'", ())
        .await
        .unwrap();
    let reopened = LocalDb::open(db.path()).await.unwrap();
    deliver_issue_notice(&reopened, &uri, "one", "Request completed", 1, true)
        .await
        .unwrap();
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM issues WHERE id=?1 AND attention='none'",
            "issue-1"
        )
        .await,
        1
    );
    db.execute(
        "UPDATE issues SET attention='needs_approval' WHERE id='issue-1'",
        (),
    )
    .await
    .unwrap();
    deliver_issue_notice(&db, &uri, "two", "Another outcome", 2, true)
        .await
        .unwrap();
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM issues WHERE id=?1 AND attention='needs_approval'",
            "issue-1"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn request_reference_owner_thread_receipt_stays_on_committed_run_after_rotation() {
    let (_temp, db) = test_db().await;
    insert_run(&db, "filing-run").await;
    insert_run(&db, "owner-run").await;
    db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('owner','project-1','owner',1,1);
             INSERT INTO jobs(id,project_id,thread_id,node_name,uri_segment,status,created_at,updated_at)
             VALUES('owner-job','project-1','owner','Thread','thread','running',1,1);
             UPDATE runs SET job_id='owner-job',project_id='project-1' WHERE id='owner-run';
             INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('owner-card','default','rebuild','open',1,1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
             VALUES('request-1','default','rebuild','install','owner-card','open',1,1);"
        ).await.unwrap();
    let mut reference = intent("reference");
    reference.destination = Some("cairn://p/proj/t/owner".into());
    reference.payload =
        json!({"run_id":"filing-run","origin_uri":"cairn://p/proj/1/1/builder/task/child"});
    let orch = orchestrator_for_delivery(db.clone());
    deliver_reference(&orch, &reference).await.unwrap();
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM events WHERE run_id=?1",
            "owner-run"
        )
        .await,
        1
    );
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM events WHERE run_id=?1",
            "filing-run"
        )
        .await,
        0
    );
    insert_run(&db, "owner-next").await;
    db.execute("UPDATE runs SET job_id='owner-job',project_id='project-1',created_at=2147483646 WHERE id='owner-next'",()).await.unwrap();
    let reopened = Arc::new(LocalDb::open(db.path()).await.unwrap());
    deliver_reference(&orchestrator_for_delivery(reopened), &reference)
        .await
        .unwrap();
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM events WHERE run_id=?1",
            "owner-run"
        )
        .await,
        1
    );
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM events WHERE run_id=?1",
            "owner-next"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn request_wake_receipt_survives_push_dismissal_and_destination_run_rotation() {
    let (_temp, db) = test_db().await;
    insert_run(&db, "run-1").await;
    db.execute_script(
        "INSERT INTO jobs(id,project_id,issue_id,node_name,status,created_at,updated_at)
             VALUES('wake-job','project-1','issue-1','builder','running',1,1);
             UPDATE runs SET job_id='wake-job' WHERE id='run-1';",
    )
    .await
    .unwrap();
    insert_run(&db, "run-2").await;
    db.execute("UPDATE runs SET job_id='wake-job' WHERE id='run-2'", ())
        .await
        .unwrap();
    let mut transition = intent("wake");
    transition.payload = json!({
        "requests":[
            {"request_uri":"cairn://requests/request-1","state":"done"},
            {"request_uri":"cairn://requests/request-2","state":"open"}
        ],
        "origin_uris":["cairn://p/proj/1/1/builder","cairn://p/proj/2/1/builder"]
    });
    let content = wake_content(&transition).unwrap();
    for expected in [
        "request-1: done",
        "request-2: open",
        "cairn://p/proj/1/1/builder",
        "cairn://p/proj/2/1/builder",
    ] {
        assert!(content.contains(expected), "{content}");
    }
    let job = "wake-job".to_string();
    for run in ["run-1", "run-2"] {
        db.write(|conn| {
            let job = job.clone();
            let content = content.clone();
            Box::pin(async move {
                cairn_core::messages::delivery::insert_system_direct_push_once_conn(
                    conn,
                    &job,
                    Some(run),
                    &content,
                    DeliveryUrgency::Steer,
                    "operator-request:stable",
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        db.execute("DELETE FROM attention_pushes", ())
            .await
            .unwrap();
    }
    assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM messages WHERE id=?1 AND content LIKE '%request-2: open%' AND content LIKE '%cairn://p/proj/2/1/builder%'",
                "reconcile:operator-request:stable"
            )
            .await,
            1
        );
    assert_eq!(
        count_one(
            &db,
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient=?1",
            &job
        )
        .await,
        0
    );
}
