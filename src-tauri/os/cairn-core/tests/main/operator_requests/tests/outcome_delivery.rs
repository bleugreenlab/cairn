use super::*;
use cairn_core::operator_requests::drain_request_outbox;
use cairn_core_base::storage::RowExt;

async fn notices(orch: &Orchestrator) -> Vec<(String, String, String)> {
    orch.db
        .local
        .query_all(
            "SELECT r.recipient_job_id, m.urgency, m.content FROM messages m
             JOIN message_recipients r ON r.message_id = m.id
             WHERE m.id LIKE 'reconcile:operator-request:%' ORDER BY m.created_at, m.id"
                .to_string(),
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap()
}

async fn told(orch: &Orchestrator) -> Vec<(String, String)> {
    orch.db
        .local
        .query_all(
            "SELECT kind, destination FROM request_outbox
             WHERE kind = 'wake' OR json_extract(payload_json, '$.phase') = 'settled'
             ORDER BY created_at, id"
                .to_string(),
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
}

const THREAD: &str = "cairn://p/project/t/devops";

fn ask(rationale: &str) -> FileOperatorRequest {
    input(RequestKind::Rebuild, None, rationale)
}

async fn accept_then_report(
    orch: &Orchestrator,
    consumer: &TestConsumer,
    id: &str,
    before_report: impl std::future::Future<Output = ()>,
) -> Vec<(String, String)> {
    let card = get(orch, id).await.unwrap().unwrap();
    let accepted = accept_card(orch, &card).await.unwrap();
    dispatch_accepted(orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    drain_request_outbox(orch).await.ok();
    let at_acceptance = told(orch).await;
    before_report.await;
    consumer
        .context()
        .report(
            orch,
            "outcome",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    drain_request_outbox(orch).await.ok();
    at_acceptance
}

#[tokio::test]
async fn a_builder_that_does_not_wait_is_woken_once_with_the_outcome_and_its_thread_is_told() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let builder = home(&orch, "run").await;
    let filed = file(&orch, &callback("run"), ask("ship it")).await.unwrap();
    assert_eq!(filed.wake_destination, builder);
    let (reply, _) = wait::filed_reply(&filed, &[]);
    assert!(
        reply.contains(&format!("Its outcome wakes {builder} when it settles")),
        "{reply}"
    );

    let at_acceptance = accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
    assert!(
        at_acceptance.is_empty(),
        "acceptance tells nobody: {at_acceptance:?}"
    );

    let mut settled = told(&orch).await;
    settled.sort();
    assert_eq!(
        settled,
        [
            ("reference".to_string(), THREAD.to_string()),
            ("wake".to_string(), builder.clone())
        ]
    );
    let sent = notices(&orch).await;
    assert_eq!(sent.len(), 2, "{sent:?}");
    let (job, urgency, content) = &sent.iter().find(|n| n.0 == "job").unwrap();
    assert_eq!((job.as_str(), urgency.as_str()), ("job", "steer"));
    assert!(
        content.contains(&format!("Operator request {} is done", filed.request.uri)),
        "{content}"
    );
    let (_, urgency, line) = &sent.iter().find(|n| n.0 == "thread-job").unwrap();
    assert_eq!(urgency, "passive", "the thread is told without a turn");
    assert!(
        line.contains(&filed.request.uri) && line.contains(&builder),
        "{line}"
    );
    assert!(line.contains(": done"), "{line}");
}

#[tokio::test]
async fn a_thread_that_files_its_own_request_is_woken_once_at_settlement() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let filed = file(&orch, &callback("thread-run"), ask("mine"))
        .await
        .unwrap();
    assert_eq!(filed.wake_destination, THREAD);

    let at_acceptance = accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
    assert!(at_acceptance.is_empty(), "{at_acceptance:?}");
    assert_eq!(
        told(&orch).await,
        [("wake".to_string(), THREAD.to_string())]
    );
    let sent = notices(&orch).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(
        (sent[0].0.as_str(), sent[0].1.as_str()),
        ("thread-job", "steer")
    );
    assert!(sent[0].2.contains("is done"), "{}", sent[0].2);
}

#[tokio::test]
async fn a_gone_filers_outcome_wakes_its_thread_and_says_the_filer_is_gone() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let builder = home(&orch, "run").await;
    let filed = file(&orch, &callback("run"), ask("ship it")).await.unwrap();
    accept_then_report(&orch, &consumer, &filed.request.id, async {
        sql(&orch, "UPDATE jobs SET status='complete' WHERE id='job'").await;
    })
    .await;

    let sent = notices(&orch).await;
    assert_eq!(sent.len(), 1, "only the thread is told: {sent:?}");
    let (job, urgency, content) = &sent[0];
    assert_eq!((job.as_str(), urgency.as_str()), ("thread-job", "steer"));
    assert!(
        content.contains(&format!("Its filer {builder} is gone (its node completed)")),
        "{content}"
    );
    assert!(
        content.contains("is done"),
        "the thread gets the outcome: {content}"
    );
}

#[tokio::test]
async fn direct_withdrawal_leaves_one_passive_line_for_the_owner() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "no longer needed").await;
    let input = WithdrawalInput::parse(&json!({"withdraw": true})).unwrap();
    withdraw_with(&orch, &callback("run"), &card.id, input)
        .await
        .unwrap();

    drain_request_outbox(&orch).await.unwrap();
    let sent = notices(&orch).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    let (job, urgency, line) = &sent[0];
    assert_eq!((job.as_str(), urgency.as_str()), ("thread-job", "passive"));
    assert!(
        line.contains(&card.uri) && line.contains("(which withdrew)"),
        "{line}"
    );
}

#[tokio::test]
async fn parent_withdrawal_notice_replays_passively_once_to_the_nonwaiting_filer() {
    use cairn_core::security::{
        registry as secrets, SecretCategory, SecretId, SecretMaterial, REDACTED,
    };
    const SECRET: &str = "withdrawal-test-Dw94Ul18-request-secret";
    let _guard = secrets::registry()
        .register(
            SecretId::new("operator-request-withdrawal-test"),
            SecretCategory::ProviderKey,
            "test-only withdrawal reason",
            SecretMaterial::from_string(SECRET.into()),
        )
        .unwrap();
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "no longer needed").await;
    file_rebuild(&orch, "thread-run", "keep open").await;
    let payload = WithdrawalInput::parse(&json!({
        "withdraw": true, "origin": "cairn://p/project/1", "reason": format!("superseded {SECRET}"),
    }))
    .unwrap();
    let result = withdraw_with(&orch, &callback("thread-run"), &card.id, payload)
        .await
        .unwrap();
    assert_eq!(result.request.state, RequestState::Open);
    let read_revision = result.request.revision;
    let old_id = &result.contribution_ids[0];
    let old = result
        .request
        .requesters
        .iter()
        .find(|c| &c.id == old_id)
        .unwrap();
    assert_eq!(
        old.withdrawal.as_ref().unwrap().reason.as_deref(),
        Some(format!("superseded {REDACTED}").as_str())
    );
    let retry =
        WithdrawalInput::parse(&json!({"withdraw":true, "origin":"cairn://p/project/1"})).unwrap();
    assert!(
        withdraw_with(&orch, &callback("thread-run"), &card.id, retry)
            .await
            .is_err()
    );
    assert_eq!(
        get(&orch, &card.id).await.unwrap().unwrap().revision,
        read_revision
    );

    drain_request_outbox(&orch).await.unwrap();
    sql(&orch, "UPDATE request_outbox SET delivered_at=NULL WHERE json_extract(payload_json, '$.phase')='withdrawn'").await;
    drain_request_outbox(&orch).await.unwrap();
    let notices = notices(&orch).await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!(
        (notices[0].0.as_str(), notices[0].1.as_str()),
        ("job", "passive")
    );
    assert!(
        notices[0].2.contains(THREAD) && notices[0].2.contains("superseded"),
        "{notices:?}"
    );
    assert!(!notices[0].2.contains(SECRET), "{notices:?}");
    assert!(told(&orch).await.is_empty());
    let refiled = file_rebuild(&orch, "run", "no longer needed").await;
    assert_eq!(refiled.id, card.id);
    assert!(refiled
        .requesters
        .iter()
        .any(|c| &c.id == old_id && !c.active && c.withdrawal.is_some()));
    assert!(refiled.requesters.iter().any(|c| &c.id != old_id
        && c.active
        && c.origin_uri == "cairn://p/project/1"
        && c.withdrawal.is_none()));
}

#[tokio::test]
async fn coalesced_builders_are_each_told_once_and_their_thread_once() {
    let orch = fixture().await;
    for statement in [
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue-2','project',2,'Other','active','thread',1,1)",
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution-2','recipe','issue-2','project','running',1,1)",
        "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job-2','execution-2','issue-2','project','Builder','running',1,1,'builder')",
        "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run-2','project','issue-2','job-2','live',1,1,'resume')",
    ] {
        sql(&orch, statement).await;
    }
    let consumer = register(&orch, RequestKind::Rebuild);
    let mut id = None;
    for run in ["run", "child-run", "run-2"] {
        let filed = file(&orch, &callback(run), ask(run)).await.unwrap();
        assert_eq!(
            *id.get_or_insert(filed.request.id.clone()),
            filed.request.id
        );
    }
    accept_then_report(&orch, &consumer, &id.unwrap(), async {}).await;

    let mut homes = vec![
        home(&orch, "run").await,
        home(&orch, "child-run").await,
        home(&orch, "run-2").await,
    ];
    homes.sort();
    let told = told(&orch).await;
    let mut woken: Vec<String> = told
        .iter()
        .filter(|(kind, _)| kind == "wake")
        .map(|(_, destination)| destination.clone())
        .collect();
    woken.sort();
    assert_eq!(woken, homes, "each builder once");
    assert_eq!(
        told.iter().filter(|(kind, _)| kind == "reference").count(),
        1,
        "the thread once: {told:?}"
    );
    let sent = notices(&orch).await;
    let mut recipients: Vec<&str> = sent.iter().map(|n| n.0.as_str()).collect();
    recipients.sort();
    assert_eq!(recipients, ["child", "job", "job-2", "thread-job"]);
    let line = &sent.iter().find(|n| n.0 == "thread-job").unwrap().2;
    for builder in &homes {
        assert!(line.contains(builder.as_str()), "{line}");
    }
}
