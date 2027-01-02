use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_secret_store::Via;
use serde_json::{json, Value};

use super::api::LinearUrls;
use super::setup::{self, AppCredentials, ProjectRef};
use super::store::{self, Outgoing};
use super::{custody, inbound, milestones, outbound, previews, sessions};
use crate::consume::{consume, Consumed, EndpointEvent};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::fixture::orchestrator;
use cairn_core::security::mcp_oauth::TokenSet;
use cairn_core_base::ingress::EndpointRecord;

const SESSION: &str = "3f2b8c1e-6d0a-4c57-9e21-7a5d4b8f0c93";
const CLIENT_SECRET: &str = "client-secret-Zq81Lm4Xv7Rt2Nc9";
const WEBHOOK_SECRET: &str = "webhook-secret-Hy53Kp8Wd6Bf1Js0";

type Reply = (u16, Value);

#[derive(Default)]
struct Linear {
    calls: Mutex<Vec<(String, String, Value)>>,
    graphql: Mutex<VecDeque<Reply>>,
    token: Mutex<VecDeque<Reply>>,
    hang_session: Mutex<Option<String>>,
    landed: Mutex<HashSet<String>>,
    organization: Mutex<Option<String>>,
    lookups: Mutex<VecDeque<Reply>>,
    hold_token: Mutex<bool>,
    token_asked: tokio::sync::Notify,
    token_released: tokio::sync::Notify,
    hold_send: Mutex<bool>,
    send_asked: tokio::sync::Notify,
    send_released: tokio::sync::Notify,
}

impl Linear {
    fn graphql(&self, status: u16, body: Value) {
        self.graphql.lock().unwrap().push_back((status, body));
    }

    fn create(&self, id: &str) -> Reply {
        if self.landed.lock().unwrap().insert(id.to_string()) {
            accepted()
        } else {
            (400, refused("INVALID_INPUT"))
        }
    }

    fn look_up(&self, id: &str) -> Reply {
        if self.landed.lock().unwrap().contains(id) {
            (
                200,
                json!({ "data": { "agentActivity": { "id": id }, "comment": { "id": id } } }),
            )
        } else {
            (400, refused("INVALID_INPUT"))
        }
    }

    fn inputs(&self) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(path, _, body)| path == "/graphql" && !body["variables"]["input"].is_null())
            .map(|(_, _, body)| body["variables"]["input"].clone())
            .collect()
    }
}

fn accepted() -> Reply {
    (
        200,
        json!({ "data": { "agentActivityCreate": { "success": true }, "commentCreate": { "success": true } } }),
    )
}

fn refused(code: &str) -> Value {
    json!({ "errors": [{ "message": "no", "extensions": { "code": code } }] })
}

fn scope_refusal() -> Value {
    json!({ "errors": [{ "message": "Invalid scope: `write` required" }] })
}

async fn linear() -> (LinearUrls, Arc<Linear>) {
    use axum::{body::Bytes, http::HeaderMap, http::StatusCode, http::Uri, Router};
    let state = Arc::new(Linear::default());
    let served = state.clone();
    let app = Router::new().fallback(move |uri: Uri, headers: HeaderMap, body: Bytes| {
        let served = served.clone();
        async move {
            let path = uri.path().to_string();
            let body = serde_json::from_slice(&body)
                .unwrap_or_else(|_| json!(String::from_utf8_lossy(&body).to_string()));
            let bearer = headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_string();
            served
                .calls
                .lock()
                .unwrap()
                .push((path.clone(), bearer, body.clone()));
            let session = body["variables"]["input"]["agentSessionId"].as_str();
            let hangs = session.is_some() && served.hang_session.lock().unwrap().as_deref() == session;
            if hangs {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            let held = path == "/token" && *served.hold_token.lock().unwrap();
            if held {
                served.token_asked.notify_one();
                served.token_released.notified().await;
            }
            let held = session.is_some() && *served.hold_send.lock().unwrap();
            if held {
                served.send_asked.notify_one();
                served.send_released.notified().await;
            }
            let query = body["query"].as_str().unwrap_or_default();
            let (status, reply) = match path.as_str() {
                "/token" => served.token.lock().unwrap().pop_front().unwrap_or((
                    200,
                    json!({ "access_token": "access-renewed-5Tg8", "refresh_token": "refresh-renewed-2Bn6", "expires_in": 86399 }),
                )),
                "/revoke" => (200, json!({})),
                _ if query.contains("CairnInstallation") => (
                    200,
                    json!({ "data": { "viewer": { "id": "app-user" }, "organization": { "id": served.organization.lock().unwrap().as_deref().unwrap_or("org"), "name": "Acme", "urlKey": "acme" } } }),
                ),
                _ if query.contains("Exists") => {
                    let scripted = served.lookups.lock().unwrap().pop_front();
                    let id = body["variables"]["id"].as_str();
                    scripted.unwrap_or_else(|| served.look_up(id.unwrap_or_default()))
                }
                _ => {
                    let scripted = served.graphql.lock().unwrap().pop_front();
                    let id = body["variables"]["input"]["id"].as_str();
                    scripted.unwrap_or_else(|| served.create(id.unwrap_or_default()))
                }
            };
            (StatusCode::from_u16(status).unwrap(), axum::Json(reply))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (
        LinearUrls {
            graphql: format!("{base}/graphql"),
            authorize: format!("{base}/authorize"),
            token: format!("{base}/token"),
            revoke: format!("{base}/revoke"),
        },
        state,
    )
}

pub(crate) async fn connect(db: &LocalDb, project_id: &str, organization: &str) {
    cairn_core::security::secret_store::open_for_test();
    cairn_core_base::ingress::upsert_endpoint(
        db,
        &EndpointRecord {
            id: format!("src_{project_id}"),
            channel_id: "ch-1".into(),
            project_id: Some(project_id.into()),
            name: "linear".into(),
            provider: "linear".into(),
            status: "active".into(),
            created_at: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    store::ensure_connection(db, project_id).await.unwrap();
    db.execute(
        "UPDATE project_linear_connections SET status = 'connected', client_id = 'client',
                endpoint_id = ?2, organization_id = ?3, webhook_secret_set = 1 WHERE project_id = ?1",
        (
            project_id.to_string(),
            format!("src_{project_id}"),
            organization.to_string(),
        ),
    )
    .await
    .unwrap();
    custody::store_client_secret(project_id, CLIENT_SECRET).unwrap();
    custody::store_tokens(
        project_id,
        &TokenSet {
            access_token: "access-first-9Kd3".into(),
            refresh_token: Some("refresh-first-7Vw1".into()),
            expires_at: None,
            scope: None,
            token_type: "Bearer".into(),
        },
        Via::Settings,
    )
    .unwrap();
}

async fn thread(db: &LocalDb, id: &str, project: &str, name: &str, status: &str) {
    db.execute(
        "INSERT INTO threads(id, project_id, name, status, created_at, updated_at) VALUES(?1, ?2, ?3, ?4, 1, 1)",
        (
            id.to_string(),
            project.to_string(),
            name.to_string(),
            status.to_string(),
        ),
    )
    .await
    .unwrap();
}

async fn handle_with_ui(db: &LocalDb) {
    setup::set_handler_thread(db, "p", Some("t")).await.unwrap();
}

pub(crate) fn body(action: &str, session: &str) -> Value {
    json!({
        "type": "AgentSessionEvent",
        "action": action,
        "organizationId": "org",
        "oauthClientId": "client",
        "promptContext": "<issue identifier=\"ENG-7\">Checkout is broken</issue>",
        "agentSession": {
            "id": session,
            "creator": { "id": "user-1", "name": "Alice" },
            "issue": { "id": "lin-issue", "identifier": "ENG-7", "title": "Checkout", "url": "https://linear.app/acme/issue/ENG-7" },
        },
    })
}

fn event(project: &str, delivery: &str, body: Value) -> EndpointEvent {
    EndpointEvent {
        relay_event_id: 1,
        endpoint_id: format!("src_{project}"),
        delivery_id: Some(delivery.into()),
        event_type: super::SESSION_EVENT.into(),
        verification: Some("linear".into()),
        sender: None,
        received_at: "2026-12-30T18:00:00.000Z".into(),
        body: Ok(body),
    }
}

async fn deliver(orch: &Orchestrator, delivery: &str, body: Value) {
    let consumed = consume(orch, event("p", delivery, body), None).await;
    assert!(
        matches!(consumed, Consumed::Delivered { .. }),
        "{consumed:?}"
    );
}

fn mentioning(text: &str) -> Value {
    let mut body = body("created", SESSION);
    body["agentSession"]["comment"] = json!({ "body": text });
    body
}

async fn queued(db: &LocalDb) -> Vec<Value> {
    db.query_all(
        "SELECT content_json FROM linear_outbound ORDER BY seq",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
    .iter()
    .map(|content| serde_json::from_str(content).unwrap())
    .collect()
}

async fn messages(db: &LocalDb, thread: &str) -> Vec<(String, Option<String>)> {
    db.query_all(
        "SELECT content, sender_appearance_json FROM messages WHERE channel_id = ?1 ORDER BY number",
        (thread.to_string(),),
        |row| Ok((row.text(0)?, row.opt_text(1)?)),
    )
    .await
    .unwrap()
}

async fn bound_thread(db: &LocalDb) -> Option<String> {
    store::session(db, "p", SESSION)
        .await
        .unwrap()
        .unwrap()
        .thread_id
}

async fn attach(db: &LocalDb) {
    db.execute(
        "UPDATE linear_sessions SET issue_id = 'i', attached_at = 5 WHERE id = ?1",
        (SESSION.to_string(),),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_new_session_is_acknowledged_and_wakes_its_thread_once() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    connect(&db, "p", "org").await;
    handle_with_ui(&db).await;

    deliver(&orch, "d-1", body("created", SESSION)).await;
    deliver(&orch, "d-1", body("created", SESSION)).await;
    outbound::send_waiting(&orch, &urls).await.unwrap();
    inbound::process_pending(&orch).await.unwrap();
    inbound::process_pending(&orch).await.unwrap();

    let inputs = linear.inputs();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0]["agentSessionId"], SESSION);
    assert_eq!(
        inputs[0]["content"],
        json!({ "type": "thought", "body": "Picked up by Cairn, routing to `ui`." })
    );
    let messages = messages(&db, "t").await;
    assert_eq!(messages.len(), 1);
    let (content, appearance) = &messages[0];
    assert!(content.contains("Linear ENG-7: Checkout"), "{content}");
    assert!(content.contains("> <issue identifier"), "{content}");
    assert!(
        content.contains("Session: cairn://p/cairn/channels/linear/sessions/1\n"),
        "{content}"
    );
    deliver(&orch, "d-2", body("created", "second-session")).await;
    deliver(&orch, "d-3", body("prompted", SESSION)).await;
    for (number, id) in [(1, SESSION), (2, "second-session")] {
        let session = store::session_numbered(&db, "p", number).await.unwrap();
        assert_eq!(session.unwrap().id, id, "numbered in filing order");
    }
    let appearance = appearance.as_deref().unwrap();
    assert!(appearance.contains("user-1") && appearance.contains("linear"));
}

#[tokio::test]
async fn a_delivery_recorded_before_a_crash_is_still_routed_after_it() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    connect(&db, "p", "org").await;
    handle_with_ui(&db).await;
    deliver(&orch, "d-1", body("created", SESSION)).await;
    db.execute("DELETE FROM linear_inbound", ()).await.unwrap();

    deliver(&orch, "d-1", body("created", SESSION)).await;
    inbound::process_pending(&orch).await.unwrap();

    assert_eq!(messages(&db, "t").await.len(), 1);
    assert_eq!(queued(&db).await.len(), 1);
}

#[tokio::test]
async fn a_session_goes_to_root_unless_a_handler_or_mention_says_otherwise() {
    for (configured, text, expected) in [
        (None, "@Cairn fix this", Some("root")),
        (Some("t"), "@Cairn fix this", Some("t")),
        (Some("t"), "@Cairn @channels fix this", Some("channels")),
        (
            Some("t"),
            "@Cairn @cairn/channels fix this",
            Some("channels"),
        ),
        (
            Some("t"),
            "@Cairn @cairn/t/channels: fix this",
            Some("channels"),
        ),
        (Some("t"), "@Cairn @alice fix this", Some("t")),
        (Some("t"), "@Cairn bump @cairn/sdk", Some("t")),
        (Some("t"), "@Cairn @shut fix this", None),
        (Some("t"), "@Cairn @cairn/nobody fix this", None),
        (Some("t"), "@Cairn @other/theirs fix this", None),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        connect(&db, "p", "org").await;
        db.execute_batch(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('q','w','Other','other','/tmp/other',1,1);",
        )
        .await
        .unwrap();
        thread(&db, "root", "p", "root", "active").await;
        thread(&db, "channels", "p", "channels", "active").await;
        thread(&db, "shut", "p", "shut", "closed").await;
        thread(&db, "theirs", "q", "theirs", "active").await;
        setup::set_handler_thread(&db, "p", configured)
            .await
            .unwrap();

        deliver(&orch, "d-1", mentioning(text)).await;

        assert_eq!(bound_thread(&db).await.as_deref(), expected, "{text}");
        let kind = if expected.is_some() {
            "thought"
        } else {
            "error"
        };
        assert_eq!(queued(&db).await[0]["type"], kind, "{text}");
    }
}

#[tokio::test]
async fn a_project_without_an_open_handler_says_so_in_linear() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    connect(&db, "p", "org").await;

    deliver(&orch, "d-1", body("created", SESSION)).await;

    assert_eq!(bound_thread(&db).await, None);
    assert_eq!(queued(&db).await[0]["type"], "error");
}

#[tokio::test]
async fn a_renamed_handler_thread_keeps_its_sessions() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    connect(&db, "p", "org").await;
    handle_with_ui(&db).await;
    deliver(&orch, "d-1", body("created", SESSION)).await;
    db.execute("UPDATE threads SET name = 'interface' WHERE id = 't'", ())
        .await
        .unwrap();

    let mut reply = body("prompted", SESSION);
    reply["agentActivity"] = json!({ "content": { "type": "prompt", "body": "any news?" }, "user": { "id": "user-2", "name": "Bob" } });
    deliver(&orch, "d-2", reply).await;
    inbound::process_pending(&orch).await.unwrap();

    let messages = messages(&db, "t").await;
    assert_eq!(messages.len(), 2);
    assert!(messages[1].0.contains("Bob replied in Linear"));
    assert!(messages[1].0.contains("> any news?"));
    let status = setup::status(
        &orch,
        ProjectRef {
            id: "p",
            key: "cairn",
        },
    )
    .await
    .unwrap();
    assert_eq!(
        status.handler_thread.as_deref(),
        Some("cairn://p/cairn/t/interface")
    );
}

#[tokio::test]
async fn a_reply_also_reaches_the_attached_issue_while_it_is_open() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    connect(&db, "p", "org").await;
    handle_with_ui(&db).await;
    deliver(&orch, "d-1", body("created", SESSION)).await;
    attach(&db).await;
    let mut reply = body("prompted", SESSION);
    reply["agentActivity"] = json!({ "content": { "type": "prompt", "body": "use Stripe" } });
    deliver(&orch, "d-2", reply).await;
    inbound::process_pending(&orch).await.unwrap();

    let to_issue = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM messages WHERE channel_type = 'issue' AND content LIKE '%> use Stripe%'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(to_issue, Some(1));
}

#[tokio::test]
async fn stop_ends_the_attached_work_and_quiets_its_progress() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    connect(&db, "p", "org").await;
    handle_with_ui(&db).await;
    deliver(&orch, "d-1", body("created", SESSION)).await;
    attach(&db).await;
    let mut stop = body("prompted", SESSION);
    stop["agentActivity"] = json!({ "signal": "stop", "content": { "type": "prompt", "body": "stop" }, "user": { "id": "user-1", "name": "Alice" } });
    deliver(&orch, "d-2", stop).await;
    inbound::process_pending(&orch).await.unwrap();

    let sent = queued(&db).await;
    assert_eq!(
        sent.last().unwrap(),
        &json!({ "type": "response", "body": "Stopped." })
    );
    milestones::reconcile(&orch).await.unwrap();
    assert_eq!(queued(&db).await.len(), sent.len(), "progress stays quiet");

    db.execute("UPDATE issues SET status = 'merged' WHERE id = 'i'", ())
        .await
        .unwrap();
    milestones::reconcile(&orch).await.unwrap();
    assert_eq!(
        queued(&db).await.last().unwrap()["body"],
        "Merged: Target",
        "an outcome is still told"
    );
}

#[tokio::test]
async fn events_from_another_workspace_app_or_project_are_refused() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    db.execute_batch(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('q','w','Other','other','/tmp/other',1,1);",
    )
    .await
    .unwrap();
    connect(&db, "p", "org").await;
    connect(&db, "q", "org").await;
    handle_with_ui(&db).await;
    let refusal = |consumed: Consumed| match consumed {
        Consumed::Undeliverable { reason, .. } => reason,
        other => panic!("{other:?}"),
    };
    for (field, delivery) in [("organizationId", "d-1"), ("oauthClientId", "d-2")] {
        let mut foreign = body("created", SESSION);
        foreign[field] = json!("someone-else");
        assert_eq!(
            refusal(consume(&orch, event("p", delivery, foreign), None).await),
            "linear_wrong_workspace"
        );
    }
    deliver(&orch, "d-3", body("created", SESSION)).await;
    assert_eq!(
        refusal(consume(&orch, event("q", "d-4", body("created", SESSION)), None).await),
        "linear_foreign_session"
    );
    assert!(store::session(&db, "q", SESSION).await.unwrap().is_none());
    assert!(setup::set_handler_thread(&db, "q", Some("t"))
        .await
        .is_err());
}

async fn opened(orch: &Orchestrator, db: &LocalDb) {
    connect(db, "p", "org").await;
    handle_with_ui(db).await;
    deliver(orch, "d-1", body("created", SESSION)).await;
}

async fn retry_now(db: &LocalDb) {
    db.execute("UPDATE linear_outbound SET next_attempt_at = NULL", ())
        .await
        .unwrap();
}

async fn states(db: &LocalDb) -> Vec<(String, String)> {
    db.query_all(
        "SELECT kind, state FROM linear_outbound ORDER BY seq",
        (),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_retry_reuses_its_id_and_accepts_that_the_first_send_landed() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    linear.graphql(502, Value::Null);
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(states(&db).await[0].1, "pending");

    let id = linear.inputs()[0]["id"].as_str().unwrap().to_string();
    linear.landed.lock().unwrap().insert(id);
    retry_now(&db).await;
    outbound::send_waiting(&orch, &urls).await.unwrap();

    let inputs = linear.inputs();
    assert_eq!(inputs.len(), 2);
    assert_eq!(inputs[0]["id"], inputs[1]["id"]);
    assert_eq!(states(&db).await[0].1, "sent");
}

#[tokio::test]
async fn a_send_that_landed_before_a_crash_is_not_sent_twice() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    for (key, kind) in [("final", "activity"), ("told", "comment")] {
        let outgoing = Outgoing::response(key, "Merged: Target").major();
        store::enqueue(&db, "p", SESSION, outgoing).await.unwrap();
        db.execute(
            "UPDATE linear_outbound SET kind = ?2 WHERE dedupe_key = ?1",
            (key.to_string(), kind.to_string()),
        )
        .await
        .unwrap();
    }
    let ids = db
        .query_all(
            "SELECT id FROM linear_outbound WHERE attempts = 0",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(ids.len(), 3);
    linear.landed.lock().unwrap().extend(ids);

    outbound::send_waiting(&orch, &urls).await.unwrap();

    let sent = |kind: &str| (kind.to_string(), "sent".to_string());
    assert_eq!(
        states(&db).await,
        [sent("activity"), sent("activity"), sent("comment")]
    );
}

async fn sign_in(orch: &Orchestrator, urls: &LinearUrls) {
    let project = ProjectRef {
        id: "p",
        key: "cairn",
    };
    let authorize = setup::begin_sign_in(orch, urls, project).await.unwrap();
    let authorize = reqwest::Url::parse(&authorize).unwrap();
    let (_, state) = authorize
        .query_pairs()
        .find(|(name, _)| name == "state")
        .unwrap();
    setup::complete_sign_in(orch, urls, &state, "code")
        .await
        .unwrap();
}

#[tokio::test]
async fn queued_work_survives_a_new_sign_in_but_not_a_new_installation() {
    for (client, organization, same) in [
        ("client", "org", true),
        ("client", "elsewhere", false),
        ("client-2", "org", false),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        let (urls, linear) = linear().await;
        opened(&orch, &db).await;
        attach(&db).await;
        store::enqueue(&db, "p", SESSION, Outgoing::response("told", "Done"))
            .await
            .unwrap();
        db.execute_batch(
            "UPDATE linear_outbound SET kind = 'comment' WHERE dedupe_key = 'told';
             UPDATE linear_outbound SET attempts = 1, next_attempt_at = 99999999999;",
        )
        .await
        .unwrap();
        *linear.organization.lock().unwrap() = Some(organization.into());
        if client != "client" {
            setup::save_app(
                &orch,
                "http://127.0.0.1:9",
                ProjectRef {
                    id: "p",
                    key: "cairn",
                },
                AppCredentials {
                    client_id: Some(client.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }

        sign_in(&orch, &urls).await;
        milestones::reconcile(&orch).await.unwrap();
        outbound::send_waiting(&orch, &urls).await.unwrap();
        inbound::process_pending(&orch).await.unwrap();

        let case = format!("{client} in {organization}");
        let state = if same { "sent" } else { "failed" };
        let states = states(&db).await;
        assert_eq!(states.len(), if same { 3 } else { 2 }, "{case}: {states:?}");
        assert!(
            states.iter().all(|(_, found)| found == state),
            "{case}: {states:?}"
        );
        assert_eq!(linear.inputs().len(), if same { 3 } else { 0 }, "{case}");
        assert_eq!(messages(&db, "t").await.len(), usize::from(same), "{case}");
        let target = sessions::Target {
            caller: sessions::Caller::Operator,
            project_id: "p".into(),
            session_id: SESSION.into(),
        };
        let hello = sessions::Activity {
            content: json!({ "type": "response", "body": "hello" }),
            ephemeral: false,
        };
        let said = sessions::say(&db, &target, &hello, false).await;
        assert_eq!(said.is_ok(), same, "{case}: {said:?}");
    }
}

#[tokio::test]
async fn stop_withdraws_progress_that_is_still_waiting_to_be_sent() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    attach(&db).await;
    outbound::send_waiting(&orch, &urls).await.unwrap();
    milestones::reconcile(&orch).await.unwrap();
    db.execute(
        "UPDATE linear_outbound SET attempts = 1, next_attempt_at = 99999999999 WHERE state = 'pending'",
        (),
    )
    .await
    .unwrap();
    let tracking = json!({ "type": "thought", "body": "Tracking this in Cairn: Target" });
    assert_eq!(queued(&db).await.last(), Some(&tracking));

    let mut stop = body("prompted", SESSION);
    stop["agentActivity"] =
        json!({ "signal": "stop", "content": { "type": "prompt", "body": "stop" } });
    deliver(&orch, "d-2", stop).await;
    inbound::process_pending(&orch).await.unwrap();
    milestones::reconcile(&orch).await.unwrap();
    outbound::send_waiting(&orch, &urls).await.unwrap();
    let told: Vec<Value> = linear
        .inputs()
        .iter()
        .map(|input| input["content"]["body"].clone())
        .collect();
    assert_eq!(
        told,
        ["Picked up by Cairn, routing to `ui`.", "Stopped."],
        "the answer does not wait behind withdrawn progress"
    );

    let mut reply = body("prompted", SESSION);
    reply["agentActivity"] = json!({ "content": { "type": "prompt", "body": "go on" } });
    deliver(&orch, "d-3", reply).await;
    inbound::process_pending(&orch).await.unwrap();
    milestones::reconcile(&orch).await.unwrap();
    assert_eq!(
        queued(&db).await.last(),
        Some(&tracking),
        "progress resumes with the session"
    );
}

#[tokio::test]
async fn progress_withdrawn_while_a_token_is_renewed_is_not_sent() {
    const PICKED_UP: &str = "Picked up by Cairn, routing to `ui`.";
    const TRACKING: &str = "Tracking this in Cairn: Target";
    for (rejected_first, expected) in [
        (false, vec![PICKED_UP, "Stopped."]),
        (true, vec![PICKED_UP, TRACKING, "Stopped."]),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        let (urls, linear) = linear().await;
        opened(&orch, &db).await;
        attach(&db).await;
        outbound::send_waiting(&orch, &urls).await.unwrap();
        milestones::reconcile(&orch).await.unwrap();
        if rejected_first {
            linear.graphql(401, refused("AUTHENTICATION_ERROR"));
        } else {
            store::set_token_expiry(&db, "p", Some(1)).await.unwrap();
        }
        *linear.hold_token.lock().unwrap() = true;
        let sending = cairn_common::task::spawn({
            let (orch, urls) = (orch.clone(), urls.clone());
            async move { outbound::send_waiting(&orch, &urls).await }
        });
        tokio::time::timeout(Duration::from_secs(5), linear.token_asked.notified())
            .await
            .expect("the send waits for a token");

        let mut stop = body("prompted", SESSION);
        stop["agentActivity"] =
            json!({ "signal": "stop", "content": { "type": "prompt", "body": "stop" } });
        deliver(&orch, "d-2", stop).await;
        inbound::process_pending(&orch).await.unwrap();
        *linear.hold_token.lock().unwrap() = false;
        linear.token_released.notify_one();
        sending.await.unwrap().unwrap();

        let told: Vec<Value> = linear
            .inputs()
            .iter()
            .map(|input| input["content"]["body"].clone())
            .collect();
        assert_eq!(told, expected, "rejected first: {rejected_first}");
    }
}

#[tokio::test]
async fn an_activity_that_may_have_landed_never_becomes_a_comment() {
    for lookup_fails in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        let (urls, linear) = linear().await;
        opened(&orch, &db).await;
        outbound::send_waiting(&orch, &urls).await.unwrap();
        let outgoing = Outgoing::response("final", "Merged: Target").major();
        store::enqueue(&db, "p", SESSION, outgoing).await.unwrap();
        db.execute(
            "UPDATE linear_outbound SET attempts = ?1 WHERE dedupe_key = 'final'",
            (outbound::MAX_ATTEMPTS - 1,),
        )
        .await
        .unwrap();
        if lookup_fails {
            linear.graphql(400, refused("INVALID_INPUT"));
            linear.lookups.lock().unwrap().push_back((502, Value::Null));
        } else {
            linear.graphql(502, Value::Null);
        }

        outbound::send_waiting(&orch, &urls).await.unwrap();

        let activity = |state: &str| ("activity".to_string(), state.to_string());
        assert_eq!(
            states(&db).await,
            [activity("sent"), activity("failed")],
            "lookup fails: {lookup_fails}"
        );
    }
}

#[tokio::test]
async fn only_a_rejected_major_activity_becomes_a_comment() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    store::enqueue(
        &db,
        "p",
        SESSION,
        Outgoing::response("final", "Merged: Target").major(),
    )
    .await
    .unwrap();
    linear.graphql(400, refused("INVALID_INPUT"));
    linear.graphql(400, refused("INVALID_INPUT"));
    outbound::send_waiting(&orch, &urls).await.unwrap();

    let states = states(&db).await;
    let named: Vec<(&str, &str)> = states
        .iter()
        .map(|(kind, state)| (kind.as_str(), state.as_str()))
        .collect();
    assert_eq!(
        named,
        [
            ("activity", "failed"),
            ("activity", "failed"),
            ("comment", "sent")
        ]
    );
    let comment = linear.inputs().pop().unwrap();
    assert_eq!(comment["issueId"], "lin-issue");
    assert_eq!(comment["body"], "Merged: Target");

    let connection = store::connection(&db, "p").await.unwrap().unwrap();
    assert_eq!(connection.status, store::CONNECTED);
    assert_eq!(
        connection.last_error.as_deref(),
        Some("Linear refused the request (400): no"),
        "the comment sent in its place does not hide the rejection"
    );
    assert!(connection.last_error_at.is_some());

    store::enqueue(&db, "p", SESSION, Outgoing::thought("next", "next"))
        .await
        .unwrap();
    outbound::send_waiting(&orch, &urls).await.unwrap();
    let connection = store::connection(&db, "p").await.unwrap().unwrap();
    assert_eq!(
        (connection.last_error, connection.last_error_at),
        (None, None)
    );
}

#[tokio::test]
async fn a_missing_scope_asks_for_sign_in_and_keeps_the_message_for_it() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    db.execute("UPDATE linear_outbound SET major = 1", ())
        .await
        .unwrap();
    linear.graphql(400, scope_refusal());
    outbound::send_waiting(&orch, &urls).await.unwrap();

    let connection = store::connection(&db, "p").await.unwrap().unwrap();
    assert_eq!(connection.status, store::NEEDS_SIGN_IN);
    assert_eq!(
        connection.last_error.as_deref(),
        Some("Linear refused the request (400): Invalid scope: `write` required")
    );
    assert!(connection.last_error_at.is_some());
    let only = |state: &str| [("activity".to_string(), state.to_string())];
    assert_eq!(states(&db).await, only("pending"));

    sign_in(&orch, &urls).await;
    let connection = store::connection(&db, "p").await.unwrap().unwrap();
    assert_eq!(connection.status, store::CONNECTED);
    assert_eq!(
        (connection.last_error, connection.last_error_at),
        (None, None)
    );
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(states(&db).await, only("sent"));
}

async fn send_across(
    orch: &Orchestrator,
    urls: &LinearUrls,
    linear: &Linear,
    meanwhile: impl std::future::Future<Output = ()>,
) {
    *linear.hold_send.lock().unwrap() = true;
    let meanwhile = async {
        linear.send_asked.notified().await;
        *linear.hold_send.lock().unwrap() = false;
        meanwhile.await;
        linear.send_released.notify_one();
    };
    let (sent, ()) = tokio::join!(outbound::send_waiting(orch, urls), meanwhile);
    sent.unwrap();
}

#[tokio::test]
async fn a_send_from_before_a_new_sign_in_does_not_change_its_error() {
    for (reply, newer, row) in [
        ((400, refused("INVALID_INPUT")), None, "failed"),
        ((502, Value::Null), None, "failed"),
        (accepted(), Some("a newer failure"), "sent"),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        let (urls, linear) = linear().await;
        opened(&orch, &db).await;
        sign_in(&orch, &urls).await;
        let ahead_of_the_clock = store::now() + 3600;
        db.execute(
            "UPDATE project_linear_connections SET connected_at = ?1",
            (ahead_of_the_clock,),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE linear_outbound SET attempts = ?1",
            (outbound::MAX_ATTEMPTS - 1,),
        )
        .await
        .unwrap();
        let case = format!("{reply:?}");
        linear.graphql(reply.0, reply.1);
        send_across(&orch, &urls, &linear, async {
            sign_in(&orch, &urls).await;
            if let Some(error) = newer {
                store::set_status(&db, "p", store::CONNECTED, Some(error))
                    .await
                    .unwrap();
            }
        })
        .await;

        assert_eq!(states(&db).await[0].1, row, "{case}");
        let connection = store::connection(&db, "p").await.unwrap().unwrap();
        assert_eq!(connection.status, store::CONNECTED, "{case}");
        assert_eq!(connection.last_error.as_deref(), newer, "{case}");
        assert_eq!(
            connection.connected_at,
            Some(ahead_of_the_clock + 1),
            "{case}: a new sign-in is told apart without the clock"
        );
    }
}

#[tokio::test]
async fn a_scope_refused_to_a_replaced_token_does_not_undo_the_new_sign_in() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    linear.graphql(400, scope_refusal());
    send_across(&orch, &urls, &linear, sign_in(&orch, &urls)).await;

    let connection = store::connection(&db, "p").await.unwrap().unwrap();
    assert_eq!(connection.status, store::CONNECTED);
    assert_eq!(connection.last_error, None);
    assert_eq!(states(&db).await[0].1, "sent");
    assert_eq!(linear.inputs().len(), 2);
}

#[tokio::test]
async fn a_rejected_token_is_renewed_once_and_a_dead_one_asks_for_sign_in() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    linear.graphql(401, refused("AUTHENTICATION_ERROR"));
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(states(&db).await[0].1, "sent");
    let bearers: Vec<String> = linear
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(path, ..)| path == "/graphql")
        .map(|(_, bearer, _)| bearer.clone())
        .collect();
    assert_eq!(
        bearers,
        ["Bearer access-first-9Kd3", "Bearer access-renewed-5Tg8"]
    );

    store::enqueue(&db, "p", SESSION, Outgoing::thought("later", "later"))
        .await
        .unwrap();
    linear.graphql(401, refused("AUTHENTICATION_ERROR"));
    linear
        .token
        .lock()
        .unwrap()
        .push_back((400, json!({ "error": "invalid_grant" })));
    outbound::send_waiting(&orch, &urls).await.unwrap();
    let connection = store::connection(&db, "p").await.unwrap().unwrap();
    assert_eq!(connection.status, store::NEEDS_SIGN_IN);
    assert_eq!(
        states(&db).await[1].1,
        "pending",
        "kept for the next sign-in"
    );
}

#[tokio::test]
async fn a_hung_session_does_not_delay_another_sessions_first_reply() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    *linear.hang_session.lock().unwrap() = Some(SESSION.into());
    cairn_common::task::spawn(outbound::maintain(orch.clone(), urls));
    let reached = |session: &'static str| {
        let linear = linear.clone();
        async move {
            while !linear
                .inputs()
                .iter()
                .any(|input| input["agentSessionId"] == session)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), reached(SESSION))
        .await
        .expect("the hung session was tried");
    deliver(&orch, "d-2", body("created", "second-session")).await;
    tokio::time::timeout(Duration::from_secs(3), reached("second-session"))
        .await
        .expect("the second session was answered while the first hung");
}

#[tokio::test]
async fn setup_sign_in_and_disconnect_keep_every_secret_out_of_the_status() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, _db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    let (relay, seen) = crate::endpoints::testing::relay().await;
    crate::endpoints::testing::connect_channel(&orch).await;
    let project = ProjectRef {
        id: "p",
        key: "cairn",
    };

    setup::prepare(&orch, &relay, project).await.unwrap();
    let prepared = setup::status(&orch, project).await.unwrap();
    assert!(prepared.webhook_url.is_some());
    assert!(!prepared.webhook_secret_held);
    assert!(setup::begin_sign_in(&orch, &urls, project).await.is_err());

    setup::save_app(
        &orch,
        &relay,
        project,
        AppCredentials {
            client_id: Some("client".into()),
            client_secret: Some(CLIENT_SECRET.into()),
            webhook_secret: Some(WEBHOOK_SECRET.into()),
        },
    )
    .await
    .unwrap();
    {
        let seen = seen.lock().unwrap();
        let rotated = seen
            .iter()
            .find(|(_, path, ..)| path.ends_with("/rotate"))
            .unwrap();
        assert_eq!(rotated.3["secret"], WEBHOOK_SECRET);
        assert_eq!(
            seen.iter()
                .filter(|call| call.3["name"] == "linear")
                .count(),
            1,
            "the address is minted once"
        );
    }

    setup::begin_sign_in(&orch, &urls, project).await.unwrap();
    let abandoned = {
        let mut sign_ins = orch.linear.sign_ins.lock().unwrap();
        let (state, pending) = sign_ins.iter_mut().next().unwrap();
        pending.created_at -= setup::SIGN_IN_MAX_AGE_SECS;
        state.clone()
    };
    assert!(setup::complete_sign_in(&orch, &urls, &abandoned, "code")
        .await
        .is_err());
    assert!(
        linear.calls.lock().unwrap().is_empty(),
        "an expired state never reaches Linear"
    );

    let authorize = setup::begin_sign_in(&orch, &urls, project).await.unwrap();
    let authorize = reqwest::Url::parse(&authorize).unwrap();
    let query: std::collections::HashMap<_, _> = authorize.query_pairs().into_owned().collect();
    assert_eq!(query["actor"], "app");
    assert_eq!(query["scope"], "read,write,app:assignable,app:mentionable");
    assert_eq!(query["prompt"], "consent");
    assert!(setup::complete_sign_in(&orch, &urls, "forged", "code")
        .await
        .is_err());
    setup::complete_sign_in(&orch, &urls, &query["state"], "code")
        .await
        .unwrap();
    assert!(
        setup::complete_sign_in(&orch, &urls, &query["state"], "code")
            .await
            .is_err(),
        "a state is spent once"
    );

    let connected = setup::status(&orch, project).await.unwrap();
    assert_eq!(connected.status, store::CONNECTED);
    assert_eq!(connected.organization_name.as_deref(), Some("Acme"));
    let shown = serde_json::to_string(&connected).unwrap();
    for secret in [
        CLIENT_SECRET,
        WEBHOOK_SECRET,
        "access-renewed",
        "refresh-renewed",
    ] {
        assert!(!shown.contains(secret), "{shown}");
    }

    assert_eq!(
        setup::disconnect(&orch, &urls, &relay, project)
            .await
            .unwrap(),
        setup::Unrevoked::default()
    );
    assert!(linear
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(path, ..)| path == "/revoke"));
    assert!(seen
        .lock()
        .unwrap()
        .iter()
        .any(|(method, ..)| method == "DELETE"));
    for slot in [custody::CLIENT_SECRET, custody::WEBHOOK_SECRET, "tokens"] {
        assert!(!custody::held("p", slot).unwrap(), "{slot}");
    }
    let after = setup::status(&orch, project).await.unwrap();
    assert_eq!(after.status, store::DISCONNECTED);
    assert_eq!(after.webhook_url, None);
    let kept = store::connection(&orch.db.local, "p")
        .await
        .unwrap()
        .unwrap();
    assert!(
        kept.connected_at.is_some(),
        "the next sign-in still counts up from this one"
    );
}

#[tokio::test]
async fn an_attached_issue_is_told_one_phase_at_a_time_and_each_once() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    opened(&orch, &db).await;
    attach(&db).await;
    let told = |sql: &'static str| {
        let (orch, db) = (orch.clone(), db.clone());
        async move {
            if !sql.is_empty() {
                db.execute_batch(sql).await.unwrap();
            }
            let before = queued(&db).await.len();
            milestones::reconcile(&orch).await.unwrap();
            milestones::reconcile(&orch).await.unwrap();
            queued(&db).await.split_off(before)
        }
    };
    let thought = |body: &str| vec![json!({ "type": "thought", "body": body })];
    assert_eq!(told("").await, thought("Tracking this in Cairn: Target"));
    assert_eq!(
        told("UPDATE jobs SET started_at = 2 WHERE id = 'writer';").await,
        thought("Work has started: Target")
    );
    assert_eq!(
        told("INSERT INTO artifacts(id, job_id, artifact_type, output_name, data, version, confirmed, created_at, updated_at) VALUES('a', 'writer', 'plan', 'plan', '{}', 1, 0, 3, 3);").await,
        thought("A plan is ready.")
    );
    assert_eq!(
        told("UPDATE artifacts SET confirmed = 1 WHERE id = 'a';").await,
        thought("The plan is settled; building it.")
    );
    let opened = told("INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, opened_at, updated_at, github_pr_url, head_sha) VALUES('m', 'writer', 'p', 'i', 'Fix checkout', 'b', 'main', 4, 4, 'https://github.com/acme/shop/pull/9', 'abc');").await;
    assert_eq!(opened.len(), 1);
    assert_eq!(opened[0]["type"], "action");
    assert_eq!(opened[0]["result"], "https://github.com/acme/shop/pull/9");
    let merged = told("UPDATE issues SET status = 'merged' WHERE id = 'i'; UPDATE merge_requests SET status = 'merged' WHERE id = 'm';").await;
    assert_eq!(
        merged,
        [
            json!({ "type": "response", "body": "Merged: Target\n\nhttps://github.com/acme/shop/pull/9" })
        ]
    );
    assert!(told("").await.is_empty());
}

#[test]
fn check_results_are_told_once_per_pushed_head() {
    use milestones::{current, Checks, Progress, PullRequest};
    let at = |head: &str, checks: Checks| {
        current(&Progress {
            number: 42,
            title: "Target".into(),
            status: "active".into(),
            generation: 0,
            attached_at: 1,
            execution: Some(1),
            plan_confirmed: Some(true),
            pull_request: Some(PullRequest {
                id: "m".into(),
                url: Some("https://example.test/9".into()),
                title: "Fix".into(),
                job_id: "writer".into(),
                head: head.into(),
                open: true,
                checks,
            }),
            report: None,
        })
    };
    let failing = at("abc", Checks::Failing);
    assert_eq!(failing.dedupe_key, at("abc", Checks::Failing).dedupe_key);
    assert_ne!(failing.dedupe_key, at("def", Checks::Failing).dedupe_key);
    assert!(failing.content["body"]
        .as_str()
        .unwrap()
        .contains("failing check"));
    assert!(at("def", Checks::Green).content["body"]
        .as_str()
        .unwrap()
        .contains("Checks are green"));
}

async fn finish_with_report(db: &LocalDb, content: &str) {
    use cairn_core::execution::report_resolution::{report_terminals, REPORT_RECIPE_YAML};
    use cairn_core::models::{
        ExecutionSnapshot, RecipeFile, RecipeSnapshot, TriggerContext, TriggerType,
    };
    let recipe = RecipeFile::from_yaml(REPORT_RECIPE_YAML)
        .unwrap()
        .into_recipe(None, Some("p".into()));
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: recipe.id.clone(),
            name: recipe.name.clone(),
            description: recipe.description.clone(),
            trigger: recipe.trigger.clone(),
            nodes: recipe.nodes.clone(),
            edges: recipe.edges.clone(),
        },
        Default::default(),
        Default::default(),
        TriggerContext {
            issue_id: Some("i".into()),
            project_id: "p".into(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    let (node, name) = report_terminals(&snapshot).pop().unwrap();
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
        (snapshot.to_json().unwrap(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET recipe_node_id = ?1 WHERE id = 'writer'",
        (node,),
    )
    .await
    .unwrap();
    for (id, version, confirmed, text) in [("r1", 1, 1, content), ("r2", 2, 0, "unconfirmed draft")]
    {
        db.execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, output_name, data, version, confirmed, created_at, updated_at)
               VALUES(?1, 'writer', ?2, ?2, ?3, ?4, ?5, 1, 1)",
            (
                id.to_string(),
                name.clone(),
                json!({ "title": "Findings", "content": text }).to_string(),
                version,
                confirmed,
            ),
        )
        .await
        .unwrap();
    }
    let home = cairn_core_base::jobs::queries::home_uri_for_job(db, "writer")
        .await
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE issues SET status = 'done', done_artifact_uri = ?1 WHERE id = 'i'",
        (format!("{home}/{name}"),),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_finished_issue_sends_its_confirmed_report_cut_to_length() {
    let long = "é".repeat(milestones::REPORT_CHARS + 1);
    for (report, expected) in [
        (None, "Finished: Target".to_string()),
        (
            Some("Use `Stripe`."),
            "Finished: Target\n\nUse `Stripe`.".to_string(),
        ),
        (
            Some(long.as_str()),
            format!(
                "Finished: Target\n\nThis report is cut to its first 50000 characters. The rest is in Cairn.\n\n{}",
                "é".repeat(milestones::REPORT_CHARS)
            ),
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        opened(&orch, &db).await;
        attach(&db).await;
        match report {
            Some(report) => finish_with_report(&db, report).await,
            None => {
                db.execute("UPDATE issues SET status = 'done' WHERE id = 'i'", ())
                    .await
                    .unwrap();
            }
        }
        milestones::reconcile(&orch).await.unwrap();
        milestones::reconcile(&orch).await.unwrap();
        let told = queued(&db).await;
        assert_eq!(told.len(), 2, "the outcome is told once");
        assert_eq!(told[1], json!({ "type": "response", "body": expected }));
    }
}

async fn working(orch: &Orchestrator, db: &LocalDb, urls: &LinearUrls) {
    opened(orch, db).await;
    attach(db).await;
    outbound::send_waiting(orch, urls).await.unwrap();
    db.execute_batch(
        "UPDATE jobs SET head_turn = 'running' WHERE id = 'writer';
         UPDATE linear_outbound SET created_at = created_at - 60;",
    )
    .await
    .unwrap();
}

async fn later(db: &LocalDb) {
    db.execute_batch(
        "UPDATE linear_outbound SET created_at = created_at - 60;
         UPDATE linear_sessions SET preview_sent_at = preview_sent_at - 60;",
    )
    .await
    .unwrap();
}

fn parameters(sent: &[Value]) -> Vec<String> {
    sent.iter()
        .filter_map(|sent| sent["content"]["parameter"].as_str())
        .map(str::to_string)
        .collect()
}

async fn called(db: &LocalDb, verb: cairn_db::storage::tool_calls::Verb, payload: Option<Value>) {
    use cairn_db::storage::tool_calls::{open, Caller, NewCall};
    let call = NewCall {
        id: uuid::Uuid::new_v4().to_string(),
        job_id: "writer".into(),
        run_id: "writer-run".into(),
        tool_use_id: None,
        verb,
        payload,
        source_uri: None,
        caller: Caller::Model,
        parent_number: None,
        received_ms: store::now() * 1000,
    };
    open(db, &call).await.unwrap();
}

async fn read_file(db: &LocalDb, name: &str) {
    let payload = json!({ "paths": [format!("file:src/{name}")] });
    called(db, cairn_db::storage::tool_calls::Verb::Read, Some(payload)).await;
}

async fn shown(db: &LocalDb) -> Vec<String> {
    store::recent_outbound(db, SESSION, 50)
        .await
        .unwrap()
        .into_iter()
        .filter(|row| row.ephemeral && row.progress)
        .map(|row| {
            let content: Value = serde_json::from_str(&row.content_json).unwrap();
            format!(
                "{} {}",
                content["action"].as_str().unwrap(),
                content["parameter"].as_str().unwrap()
            )
        })
        .collect()
}

#[tokio::test]
async fn previews_reach_linear_as_ephemeral_actions_without_any_private_text() {
    use cairn_db::storage::tool_calls::Verb;
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    working(&orch, &db, &urls).await;
    let before = linear.inputs().len();
    for (verb, payload, expected) in [
        (
            Verb::Run,
            Some(
                json!({ "commands": [{ "command": "psql -c 'SELECT planted'", "description": "planted" }] }),
            ),
            "Running command",
        ),
        (
            Verb::Search,
            Some(json!({ "items": [{ "pattern": "planted.*" }] })),
            "Searching codebase",
        ),
        (
            Verb::Write,
            Some(
                json!({ "changes": [{ "target": "file:/Users/planted/key.pem", "mode": "create", "payload": { "content": "planted" } }] }),
            ),
            "Editing a file",
        ),
        (
            Verb::Read,
            Some(json!({ "paths": ["cairn://db?sql=SELECT planted"] })),
            "Reading project records",
        ),
        (Verb::Write, None, "Reading project records"),
        (
            Verb::Write,
            Some(
                json!({ "changes": [{ "target": "cairn:@/channels/linear/sessions/1", "payload": { "content": "planted" } }] }),
            ),
            "Reading project records",
        ),
    ] {
        called(&db, verb, payload).await;
        previews::reconcile(&orch).await.unwrap();
        outbound::send_waiting(&orch, &urls).await.unwrap();
        assert_eq!(shown(&db).await, [expected]);
        later(&db).await;
    }
    let sent = linear.inputs().split_off(before);
    assert_eq!(
        sent.len(),
        4,
        "a withheld call and a Linear write say nothing"
    );
    for input in &sent {
        assert_eq!(input["ephemeral"], true);
        assert_eq!(input["content"]["type"], "action");
        assert!(!input.to_string().contains("planted"), "{input}");
    }
    let ids: HashSet<String> = sent.iter().map(|input| input["id"].to_string()).collect();
    assert_eq!(ids.len(), sent.len());
    assert!(linear.inputs()[0].get("ephemeral").is_none());
}

#[tokio::test]
async fn a_running_batch_is_previewed_from_its_ledger() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, _linear) = linear().await;
    working(&orch, &db, &urls).await;
    let payload = json!({ "commands": [{ "command": "cargo test planted" }] });
    called(&db, cairn_db::storage::tool_calls::Verb::Run, None).await;
    db.execute(
        "INSERT INTO run_batch_payloads(request_id, job_id, payload_json, payload_bytes, received_ms) VALUES('req', 'writer', ?1, 1, 1)",
        (payload.to_string(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE tool_calls SET withheld = 0, batch_request_id = 'req'",
        (),
    )
    .await
    .unwrap();
    previews::reconcile(&orch).await.unwrap();
    assert_eq!(shown(&db).await, ["Running tests"]);
}

#[tokio::test]
async fn previews_are_spaced_out_and_only_the_newest_is_kept() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    working(&orch, &db, &urls).await;
    let before = linear.inputs().len();

    read_file(&db, "a.rs").await;
    previews::reconcile(&orch).await.unwrap();
    db.execute(
        "UPDATE linear_outbound SET attempts = 3, next_attempt_at = 99999999999 WHERE state = 'pending'",
        (),
    )
    .await
    .unwrap();
    let waiting = store::next_outbound(&db, SESSION).await.unwrap().unwrap();
    read_file(&db, "b.rs").await;
    previews::reconcile(&orch).await.unwrap();
    assert_eq!(shown(&db).await, ["Reading a.rs"], "too soon");

    later(&db).await;
    previews::reconcile(&orch).await.unwrap();
    assert_eq!(shown(&db).await, ["Reading b.rs"]);
    let replaced = store::next_outbound(&db, SESSION).await.unwrap().unwrap();
    assert_ne!(replaced.id, waiting.id);
    assert_eq!(
        (replaced.attempts, replaced.next_attempt_at),
        (3, Some(99_999_999_999)),
        "a new preview does not skip the backoff"
    );

    store::enqueue(&db, "p", SESSION, Outgoing::thought("next", "A milestone"))
        .await
        .unwrap();
    outbound::send_waiting(&orch, &urls).await.unwrap();
    let sent = linear.inputs().split_off(before);
    assert_eq!(
        sent.len(),
        1,
        "a stuck preview does not hold up a milestone"
    );
    assert_eq!(sent[0]["content"]["body"], "A milestone");

    later(&db).await;
    previews::reconcile(&orch).await.unwrap();
    outbound::send_waiting(&orch, &urls).await.unwrap();
    later(&db).await;
    previews::reconcile(&orch).await.unwrap();
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(linear.inputs().len(), before + 2, "the same words once");
}

#[tokio::test]
async fn a_preview_replaced_while_it_is_being_sent_leaves_the_new_one_to_send() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    working(&orch, &db, &urls).await;
    let before = linear.inputs().len();
    read_file(&db, "a.rs").await;
    previews::reconcile(&orch).await.unwrap();
    send_across(&orch, &urls, &linear, async {
        later(&db).await;
        read_file(&db, "b.rs").await;
        previews::reconcile(&orch).await.unwrap();
    })
    .await;
    assert_eq!(parameters(&linear.inputs().split_off(before)), ["a.rs"]);
    assert_eq!(shown(&db).await, ["Reading b.rs"]);

    later(&db).await;
    outbound::send_waiting(&orch, &urls).await.unwrap();
    let sent = linear.inputs().split_off(before);
    assert_eq!(parameters(&sent), ["a.rs", "b.rs"]);
    assert_ne!(sent[0]["id"], sent[1]["id"]);
}

#[tokio::test]
async fn a_late_preview_still_spaces_the_next_one_but_nothing_else() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    working(&orch, &db, &urls).await;
    let before = linear.inputs().len();
    read_file(&db, "a.rs").await;
    previews::reconcile(&orch).await.unwrap();
    later(&db).await;
    linear.graphql(502, Value::Null);
    outbound::send_waiting(&orch, &urls).await.unwrap();
    retry_now(&db).await;
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(
        linear.inputs().len(),
        before + 1,
        "a retry keeps the interval too"
    );
    later(&db).await;
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(linear.inputs().len(), before + 2);

    read_file(&db, "b.rs").await;
    previews::reconcile(&orch).await.unwrap();
    assert_eq!(shown(&db).await, ["Reading b.rs"]);
    db.execute(
        "INSERT INTO linear_outbound(id, project_id, session_id, dedupe_key, kind, content_json, created_at)
           VALUES('fallback', 'p', ?1, 'comment:x', 'comment', '{\"body\":\"Merged\"}', 1)",
        (SESSION.to_string(),),
    )
    .await
    .unwrap();
    outbound::send_waiting(&orch, &urls).await.unwrap();
    let sent = linear.inputs().split_off(before);
    assert_eq!(parameters(&sent), ["a.rs", "a.rs"], "b.rs waits its turn");
    assert_eq!(
        sent[2]["body"], "Merged",
        "what is queued behind it does not wait"
    );

    later(&db).await;
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(
        parameters(&linear.inputs().split_off(before)),
        ["a.rs", "a.rs", "b.rs"]
    );
}

#[tokio::test]
async fn a_waiting_preview_is_not_sent_once_the_work_has_moved_on() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    working(&orch, &db, &urls).await;
    let before = linear.inputs().len();
    read_file(&db, "a.rs").await;
    previews::reconcile(&orch).await.unwrap();
    read_file(&db, "b.rs").await;
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(linear.inputs().len(), before);
    assert!(shown(&db).await.is_empty());

    previews::reconcile(&orch).await.unwrap();
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(
        parameters(&linear.inputs().split_off(before)),
        ["b.rs"],
        "a withdrawn preview starts no interval"
    );
}

#[tokio::test]
async fn withdrawing_a_checked_preview_leaves_its_replacement() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, _linear) = linear().await;
    working(&orch, &db, &urls).await;
    read_file(&db, "a.rs").await;
    previews::reconcile(&orch).await.unwrap();
    let checked = store::next_outbound(&db, SESSION).await.unwrap().unwrap();
    later(&db).await;
    read_file(&db, "b.rs").await;
    previews::reconcile(&orch).await.unwrap();
    store::withdraw(&db, &checked.id).await.unwrap();
    assert_eq!(shown(&db).await, ["Reading b.rs"]);
}

#[tokio::test]
async fn a_waiting_preview_is_not_sent_once_its_issue_or_work_is_gone() {
    for change in ["detach", "reattach", "idle", "resolved"] {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        let (urls, linear) = linear().await;
        working(&orch, &db, &urls).await;
        let before = linear.inputs().len();
        db.execute_batch(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i2','p',43,'Other','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e2','build','i2','p','running',1,1);
             INSERT INTO jobs(id,execution_id,issue_id,project_id,status,head_turn,uri_segment,node_name,created_at,updated_at)
               VALUES('other','e2','i2','p','running','running','builder','builder',1,1);",
        )
        .await
        .unwrap();
        read_file(&db, "private-a.rs").await;
        previews::reconcile(&orch).await.unwrap();
        assert_eq!(shown(&db).await, ["Reading private-a.rs"]);

        let target = sessions::Target {
            caller: sessions::Caller::Operator,
            project_id: "p".into(),
            session_id: SESSION.into(),
        };
        match change {
            "detach" => sessions::set_issue(&db, &target, None, false)
                .await
                .unwrap(),
            "reattach" => sessions::set_issue(&db, &target, Some(43), false)
                .await
                .unwrap(),
            "idle" => db
                .execute_batch("UPDATE jobs SET head_turn = 'idle' WHERE id = 'writer';")
                .await
                .unwrap(),
            _ => db
                .execute_batch("UPDATE issues SET status = 'closed' WHERE id = 'i';")
                .await
                .unwrap(),
        }
        outbound::send_waiting(&orch, &urls).await.unwrap();
        later(&db).await;
        outbound::send_waiting(&orch, &urls).await.unwrap();
        assert_eq!(linear.inputs().len(), before, "{change}");
        assert!(shown(&db).await.is_empty(), "{change}");
    }
}

#[tokio::test]
async fn a_question_keeps_previews_back_until_it_is_answered() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, _linear) = linear().await;
    working(&orch, &db, &urls).await;
    let question = Outgoing::typed("elicitation", "ask", "Which one?");
    store::enqueue(&db, "p", SESSION, question).await.unwrap();
    later(&db).await;
    read_file(&db, "a.rs").await;
    previews::reconcile(&orch).await.unwrap();
    assert!(shown(&db).await.is_empty());

    let mut reply = body("prompted", SESSION);
    reply["agentActivity"] = json!({ "content": { "type": "prompt", "body": "the first" } });
    deliver(&orch, "d-2", reply).await;
    previews::reconcile(&orch).await.unwrap();
    assert_eq!(shown(&db).await, ["Reading a.rs"]);
}

#[tokio::test]
async fn stop_and_resolution_end_previews() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, _linear) = linear().await;
    working(&orch, &db, &urls).await;
    read_file(&db, "a.rs").await;
    previews::reconcile(&orch).await.unwrap();
    assert_eq!(shown(&db).await, ["Reading a.rs"]);
    let mut stop = body("prompted", SESSION);
    stop["agentActivity"] =
        json!({ "signal": "stop", "content": { "type": "prompt", "body": "stop" } });
    deliver(&orch, "d-2", stop).await;
    inbound::process_pending(&orch).await.unwrap();
    assert!(
        shown(&db).await.is_empty(),
        "an unsent preview is withdrawn"
    );

    let resume = "UPDATE jobs SET status = 'running', head_turn = 'running' WHERE id = 'writer';";
    for (sql, expected) in [
        ("", 0),
        (
            "UPDATE linear_sessions SET stopped_at = NULL; UPDATE issues SET status = 'done';",
            0,
        ),
        ("UPDATE issues SET status = 'active';", 1),
    ] {
        db.execute_batch(&format!("{resume}{sql}")).await.unwrap();
        later(&db).await;
        previews::reconcile(&orch).await.unwrap();
        assert_eq!(shown(&db).await.len(), expected, "{sql}");
    }
}

#[tokio::test]
async fn a_rejected_ephemeral_activity_never_becomes_a_comment() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let (urls, linear) = linear().await;
    opened(&orch, &db).await;
    outbound::send_waiting(&orch, &urls).await.unwrap();
    let target = sessions::Target {
        caller: sessions::Caller::Operator,
        project_id: "p".into(),
        session_id: SESSION.into(),
    };
    let passing = sessions::Activity {
        content: json!({ "type": "thought", "body": "Nearly there" }),
        ephemeral: true,
    };
    sessions::say(&db, &target, &passing, false).await.unwrap();
    db.execute(
        "UPDATE linear_outbound SET major = 1 WHERE state = 'pending'",
        (),
    )
    .await
    .unwrap();
    linear.graphql(400, refused("INVALID_INPUT"));
    outbound::send_waiting(&orch, &urls).await.unwrap();
    assert_eq!(linear.inputs().last().unwrap()["ephemeral"], true);
    let activity = |state: &str| ("activity".to_string(), state.to_string());
    assert_eq!(states(&db).await, [activity("sent"), activity("failed")]);
}
