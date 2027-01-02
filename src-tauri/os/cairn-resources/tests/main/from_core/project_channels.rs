use cairn_common::contract::ChangeItem;
use cairn_common::protocol::DispatchOrigin;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::mcp_oauth::TokenSet;
use cairn_ingress::linear::{custody, store};
use serde_json::{json, Value};

use super::pages::seeded;

const CHANNELS: &str = "cairn://p/prj/channels";
const LINEAR: &str = "cairn://p/prj/channels/linear";
const SESSION: &str = "cairn://p/prj/channels/linear/sessions/1";
const SECRETS: [&str; 5] = [
    "client-secret-Qm4Zt8",
    "webhook-secret-Lp7Rv2",
    "access-token-Hx5Kw9",
    "refresh-token-Bn3Jd6",
    "relay-path-Ty1Gc4",
];

#[derive(Clone, Copy)]
enum From {
    Operator,
    Run(&'static str),
    Nobody,
}

async fn send(
    orch: &Orchestrator,
    from: From,
    target: &str,
    mode: ChangeMode,
    payload: Value,
    dry_run: bool,
) -> Result<String, String> {
    let item = ChangeItem {
        target: target.to_string(),
        mode,
        payload: Some(payload),
    };
    let request = McpCallbackRequest {
        cwd: "/tmp".to_string(),
        run_id: match from {
            From::Run(run) => Some(run.to_string()),
            From::Operator | From::Nobody => None,
        },
        origin: matches!(from, From::Operator).then_some(DispatchOrigin::DesktopOperator),
        tool: "write".to_string(),
        ..Default::default()
    };
    cairn_resources::testing::mutations::dispatch_resource_change(orch, &request, 0, &item, dry_run)
        .await
        .map(|change| change.summary)
        .map_err(|failure| failure.error)
}

async fn patch(orch: &Orchestrator, target: &str, payload: Value) -> Result<String, String> {
    send(
        orch,
        From::Run("node-run"),
        target,
        ChangeMode::Patch,
        payload,
        false,
    )
    .await
}

async fn say(orch: &Orchestrator, payload: Value) -> Result<String, String> {
    send(
        orch,
        From::Run("roadmap-run"),
        SESSION,
        ChangeMode::Append,
        payload,
        false,
    )
    .await
}

async fn read(orch: &Orchestrator, uri: &str) -> String {
    let page = cairn_mcp::handlers::read::batch::testing::read_batch_envelope(orch, json!([uri]))
        .await
        .text;
    for secret in SECRETS {
        assert!(!page.contains(secret), "{uri} shows {secret}: {page}");
    }
    page
}

async fn sql(orch: &Orchestrator, script: &str) {
    orch.db.local.execute_script(script).await.unwrap();
}

async fn fixture() -> Orchestrator {
    cairn_core::security::secret_store::open_for_test();
    let (orch, _) = seeded().await;
    sql(
        &orch,
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('root-t','p','root',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('q','default','Q','other','/tmp/q',1,1);
         INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('q-t','q','secretive',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('q-i','q',9,'Theirs','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('q-e','build','q-i','q','running',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,node_name,uri_segment,agent_config_id,status,created_at,updated_at)
           VALUES('q-j','q','q-i','q-e','Builder','builder','build','running',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at) VALUES('other-run','q','q-j','live',1,1);",
    )
    .await;
    orch
}

async fn connect(orch: &Orchestrator) {
    sql(
        orch,
        &format!(
            "INSERT INTO ingress_endpoints(id,channel_id,project_id,name,provider,status,created_at,url)
               VALUES('end-1','ch','p','linear','linear','active',1,'https://relay.example/{}');
             INSERT INTO project_linear_connections
               (project_id,status,client_id,endpoint_id,webhook_secret_set,organization_id,organization_name,organization_url_key,created_at,updated_at)
               VALUES('p','connected','client-1','end-1',1,'org-1','Acme','acme',1,1);
             INSERT INTO linear_sessions
               (id,project_id,number,client_id,organization_id,linear_issue_id,linear_issue_identifier,linear_issue_title,linear_issue_url,actor_name,thread_id,stopped_at,created_at,updated_at)
               VALUES('ses-1','p',1,'client-1','org-1','lin-1','ENG-1','Login fails' || char(10) || '## Owned `now`','https://linear.app/acme/issue/ENG-1','Ada','root-t',5,1,1),
                     ('ses-q','q',2,'client-2','org-2','lin-2','OPS-2','Their plans',NULL,'Eve','q-t',NULL,1,1);",
            SECRETS[4]
        ),
    )
    .await;
    custody::store_client_secret("p", SECRETS[0]).unwrap();
    custody::store_webhook_secret("p", SECRETS[1]).unwrap();
    let tokens = TokenSet {
        access_token: SECRETS[2].into(),
        refresh_token: Some(SECRETS[3].into()),
        expires_at: None,
        scope: None,
        token_type: "Bearer".into(),
    };
    let via = serde_json::from_value(json!("settings")).unwrap();
    custody::store_tokens("p", &tokens, via).unwrap();
}

fn assert_shows(page: &str, parts: &[&str]) {
    for part in parts {
        assert!(page.contains(part), "no `{part}` in {page}");
    }
}

async fn attached(orch: &Orchestrator) -> store::Session {
    store::session(&orch.db.local, "p", "ses-1")
        .await
        .unwrap()
        .unwrap()
}

async fn queued(orch: &Orchestrator) -> Vec<(String, Value)> {
    store::recent_outbound(&orch.db.local, "ses-1", 10)
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.state, serde_json::from_str(&row.content_json).unwrap()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_follow_the_connection_and_show_no_secret() {
    let orch = fixture().await;
    let list = read(&orch, CHANNELS).await;
    assert_shows(
        &list,
        &[
            &format!("[Linear]({LINEAR}) · not connected"),
            "cairn://p/prj/t/root (the default",
        ],
    );
    assert!(!list.contains("cairn://p/prj/t/channels"), "{list}");
    assert_shows(
        &read(&orch, LINEAR).await,
        &[
            "not connected to Linear. The operator sets it up in the project's Settings",
            "None yet.",
        ],
    );
    assert!(read(&orch, SESSION).await.contains("No Linear session"));

    connect(&orch).await;
    sql(
        &orch,
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('ch-t','p','channels',1,1);
         INSERT INTO linear_outbound(id,project_id,session_id,dedupe_key,kind,content_json,state,attempts,last_error,created_at)
           VALUES('o1','p','ses-1','k1','activity','{\"type\":\"thought\",\"body\":\"Looking\\n## Owned\"}','failed',3,'rejected' || char(10) || '## Owned',1);",
    )
    .await;
    assert_shows(
        &read(&orch, CHANNELS).await,
        &["· connected ·", "It is at cairn://p/prj/t/channels"],
    );
    let linear = read(&orch, LINEAR).await;
    assert_shows(
        &linear,
        &[
            "- **Status:** connected",
            "`Acme` (`acme`)",
            "- **Webhook endpoint:** active, 0 rejected deliveries",
            "`ENG-1` `Login fails ## Owned 'now'` · from `Ada`",
            "Recent sessions (1 of 1)",
        ],
    );
    assert!(!linear.contains("Setup is not finished"), "{linear}");
    let session = read(&orch, SESSION).await;
    assert_shows(
        &session,
        &[
            "https://linear.app/acme/issue/ENG-1",
            "- **Linear's session id:** `ses-1`",
            "- **Triggered by:** `Ada`",
            "- **Bound thread:** cairn://p/prj/t/root",
            "- thought · failed after 3 attempts",
            "  - error: `rejected ## Owned`",
            "  > ## Owned",
        ],
    );
    for page in [&linear, &session] {
        assert!(
            !page.lines().any(|line| line.starts_with("## Owned")),
            "{page}"
        );
    }
    let theirs = read(&orch, "cairn://p/prj/channels/linear/sessions/2").await;
    assert!(theirs.contains("No Linear session"), "{theirs}");
    assert!(!theirs.contains("Their plans"), "{theirs}");

    sql(
        &orch,
        "UPDATE project_linear_connections SET status='needs_sign_in', last_error='Linear refused to renew the sign-in', last_error_at=1;",
    )
    .await;
    assert!(read(&orch, CHANNELS).await.contains("· signed out ·"));
    assert_shows(
        &read(&orch, LINEAR).await,
        &[
            "until the operator signs in again in the project's Settings",
            "- **Last error:** `Linear refused to renew the sign-in`",
        ],
    );
    read(&orch, SESSION).await;

    sql(
        &orch,
        "UPDATE project_linear_connections SET status='setup', webhook_secret_set=0;",
    )
    .await;
    assert!(read(&orch, LINEAR).await.contains(
        "Still needed: the webhook signing secret, a sign-in to Linear. The operator finishes it"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_handler_is_an_open_thread_of_the_same_project_in_either_spelling() {
    let orch = fixture().await;
    connect(&orch).await;
    sql(
        &orch,
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('ch-t','p','channels',1,1);
         INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('old-t','p','finished','closed',1,1);",
    )
    .await;
    let handler = || async {
        store::connection(&orch.db.local, "p")
            .await
            .unwrap()
            .unwrap()
            .handler_thread_id
    };
    let to = |uri: &str| json!({ "handlerThread": uri });

    let previewed = send(
        &orch,
        From::Operator,
        LINEAR,
        ChangeMode::Patch,
        to("cairn://p/prj/t/channels"),
        true,
    )
    .await
    .unwrap();
    assert!(
        previewed.contains("cairn://p/prj/t/channels"),
        "{previewed}"
    );
    assert_eq!(handler().await, None, "a dry run writes nothing");

    patch(&orch, LINEAR, to("cairn://p/prj/t/channels"))
        .await
        .unwrap();
    assert_eq!(handler().await.as_deref(), Some("ch-t"));
    let summary = patch(&orch, LINEAR, to("cairn://p/prj/devops"))
        .await
        .unwrap();
    assert!(summary.contains("cairn://p/prj/t/devops"), "{summary}");
    let devops = handler().await;
    assert!(read(&orch, LINEAR)
        .await
        .contains("cairn://p/prj/t/devops (configured)"));

    for (uri, why) in [
        (
            CHANNELS,
            "For the thread of that name write cairn://p/prj/t/channels",
        ),
        ("cairn://p/prj/t/finished", "is not an open thread of prj"),
        ("cairn://p/prj/t/absent", "is not an open thread of prj"),
        (
            "cairn://p/other/t/secretive",
            "is not an open thread of prj",
        ),
        ("cairn://p/prj/7", "is not a thread address"),
        ("devops", "is not a thread address"),
    ] {
        let refused = patch(&orch, LINEAR, to(uri)).await.unwrap_err();
        assert!(refused.contains(why), "{uri}: {refused}");
    }
    assert_eq!(handler().await, devops);

    sql(
        &orch,
        "UPDATE threads SET status='closed' WHERE name='devops';",
    )
    .await;
    assert_shows(
        &read(&orch, LINEAR).await,
        &["cairn://p/prj/t/root (the root thread, because the configured cairn://p/prj/t/devops is closed)"],
    );
    patch(&orch, LINEAR, json!({ "handlerThread": null }))
        .await
        .unwrap();
    assert_eq!(handler().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_to_the_bare_address_is_told_where_the_thread_is() {
    let orch = fixture().await;
    let message = || {
        send(
            &orch,
            From::Run("node-run"),
            CHANNELS,
            ChangeMode::Append,
            json!({ "content": "hello" }),
            false,
        )
    };
    let refused = message().await.unwrap_err();
    assert!(!refused.contains("/t/channels"), "{refused}");
    sql(
        &orch,
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('ch-t','p','channels',1,1);",
    )
    .await;
    let refused = message().await.unwrap_err();
    assert!(
        refused.contains("The thread of that name is at cairn://p/prj/t/channels"),
        "{refused}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_is_queued_and_says_it_is_not_delivered_yet() {
    let orch = fixture().await;
    connect(&orch).await;
    let hello = json!({ "kind": "response", "content": "Fixed." });
    send(
        &orch,
        From::Operator,
        SESSION,
        ChangeMode::Append,
        hello.clone(),
        true,
    )
    .await
    .unwrap();
    for (payload, why) in [
        (
            json!({ "kind": "response", "content": " \n" }),
            "cannot be empty",
        ),
        (
            json!({ "kind": "error", "content": "x" }),
            "not one of response",
        ),
        (
            json!({ "kind": "action", "content": "x" }),
            "content does not go with kind action",
        ),
        (
            json!({ "kind": "action", "action": "Comparing" }),
            "parameter is text to show",
        ),
        (
            json!({ "kind": "thought", "content": "x", "result": "y" }),
            "result does not go with kind thought",
        ),
        (
            json!({ "kind": "response", "content": "x", "ephemeral": true }),
            "Linear keeps every response",
        ),
        (
            json!({ "kind": "elicitation", "content": "x", "ephemeral": true }),
            "Linear keeps every elicitation",
        ),
        (
            json!({ "kind": "thought", "content": "é".repeat(250_001) }),
            "at most 250000",
        ),
    ] {
        let refused = say(&orch, payload).await.unwrap_err();
        assert!(refused.contains(why), "{refused}");
    }
    assert!(queued(&orch).await.is_empty());

    let summary = say(&orch, hello.clone()).await.unwrap();
    assert!(
        summary.contains("Queued the response for Linear, not delivered yet"),
        "{summary}"
    );
    say(&orch, hello.clone()).await.unwrap();
    let row = (
        "pending".to_string(),
        json!({ "type": "response", "body": "Fixed." }),
    );
    assert_eq!(
        queued(&orch).await,
        [row.clone(), row],
        "the same words may be sent twice"
    );

    sql(
        &orch,
        "UPDATE project_linear_connections SET status='needs_sign_in';",
    )
    .await;
    let waiting = say(
        &orch,
        json!({ "kind": "elicitation", "content": "Which one?" }),
    )
    .await
    .unwrap();
    assert!(
        waiting.contains("waits until the operator signs in"),
        "{waiting}"
    );
    for status in ["setup", "disconnected"] {
        sql(
            &orch,
            &format!("UPDATE project_linear_connections SET status='{status}';"),
        )
        .await;
        let refused = say(&orch, hello.clone()).await.unwrap_err();
        assert!(refused.contains("not connected to Linear"), "{refused}");
    }
    assert_eq!(queued(&orch).await.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_issue_of_the_same_project_attaches_and_detaches() {
    let orch = fixture().await;
    connect(&orch).await;
    let to = |uri: &str| json!({ "issue": uri });
    send(
        &orch,
        From::Operator,
        SESSION,
        ChangeMode::Patch,
        to("cairn://p/prj/7"),
        true,
    )
    .await
    .unwrap();
    for uri in [
        "cairn://p/other/9",
        "cairn://p/prj/9",
        "cairn://p/prj/t/devops",
    ] {
        let refused = patch(&orch, SESSION, to(uri)).await.unwrap_err();
        assert!(!refused.contains("Theirs"), "{refused}");
    }
    let untouched = attached(&orch).await;
    assert_eq!((untouched.issue_id, untouched.stopped_at), (None, Some(5)));

    patch(&orch, SESSION, to("cairn://p/prj/7")).await.unwrap();
    let session = attached(&orch).await;
    assert_eq!(session.issue_number, Some(7));
    assert!(session.attached_at.is_some());
    assert_eq!(session.stopped_at, None);
    assert!(read(&orch, SESSION)
        .await
        .contains("- **Attached Cairn issue:** cairn://p/prj/7, attached"));

    patch(&orch, SESSION, json!({ "issue": null }))
        .await
        .unwrap();
    let session = attached(&orch).await;
    assert_eq!((session.issue_id, session.attached_at), (None, None));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_operator_and_the_projects_own_runs_write_and_only_to_its_sessions() {
    let orch = fixture().await;
    connect(&orch).await;
    let writes = [
        (
            LINEAR,
            ChangeMode::Patch,
            json!({ "handlerThread": "cairn://p/prj/t/devops" }),
        ),
        (
            SESSION,
            ChangeMode::Append,
            json!({ "kind": "thought", "content": "hi" }),
        ),
        (
            SESSION,
            ChangeMode::Patch,
            json!({ "issue": "cairn://p/prj/7" }),
        ),
    ];
    for (from, why) in [
        (From::Run("other-run"), "this project's own agents"),
        (
            From::Nobody,
            "requires the desktop operator or an authenticated run",
        ),
    ] {
        for (target, mode, payload) in &writes {
            for dry_run in [true, false] {
                let refused = send(&orch, from, target, *mode, payload.clone(), dry_run)
                    .await
                    .unwrap_err();
                assert!(refused.contains(why), "{target}: {refused}");
            }
        }
    }
    let theirs = "cairn://p/prj/channels/linear/sessions/2";
    for (_, mode, payload) in &writes[1..] {
        let refused = send(&orch, From::Operator, theirs, *mode, payload.clone(), false)
            .await
            .unwrap_err();
        assert!(
            refused.contains("this project has no Linear session 2"),
            "{refused}"
        );
    }
    assert!(queued(&orch).await.is_empty());
    assert_eq!(attached(&orch).await.issue_id, None);

    for from in [
        From::Operator,
        From::Run("node-run"),
        From::Run("roadmap-run"),
    ] {
        for (target, mode, payload) in &writes {
            send(&orch, from, target, *mode, payload.clone(), false)
                .await
                .unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actions_and_passing_notes_are_queued_as_linear_takes_them() {
    let orch = fixture().await;
    connect(&orch).await;
    for payload in [
        json!({ "kind": "thought", "content": "Nearly there", "ephemeral": true }),
        json!({ "kind": "action", "action": "Comparing", "parameter": "two flows", "ephemeral": true }),
        json!({ "kind": "action", "action": "Compared", "parameter": "two flows", "result": "Same" }),
        json!({ "kind": "response", "content": "Done", "ephemeral": false }),
    ] {
        say(&orch, payload).await.unwrap();
    }
    let rows: Vec<(bool, Value)> = store::recent_outbound(&orch.db.local, "ses-1", 10)
        .await
        .unwrap()
        .into_iter()
        .rev()
        .map(|row| {
            assert!(!row.major && !row.progress);
            (
                row.ephemeral,
                serde_json::from_str(&row.content_json).unwrap(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (true, json!({ "type": "thought", "body": "Nearly there" })),
            (
                true,
                json!({ "type": "action", "action": "Comparing", "parameter": "two flows" })
            ),
            (
                false,
                json!({ "type": "action", "action": "Compared", "parameter": "two flows", "result": "Same" })
            ),
            (false, json!({ "type": "response", "body": "Done" })),
        ]
    );
    assert!(read(&orch, SESSION)
        .await
        .contains("- action · shown until the next activity · queued"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attaching_tells_an_issue_at_work_and_wakes_nobody() {
    let orch = fixture().await;
    connect(&orch).await;
    sql(
        &orch,
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('live','p',31,'Live','active',1,1),('idle','p',32,'Idle','active',1,1),
                 ('backlog','p',33,'Backlog','backlog',1,1),('over','p',34,'Over','merged',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('live-e','build','live','p','running',1,1),('idle-e','build','idle','p','running',1,1),
                 ('over-e','build','over','p','running',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,node_name,uri_segment,status,created_at,updated_at)
           VALUES('live-j','p','live','live-e','Builder','builder','running',1,1),
                 ('idle-j','p','idle','idle-e','Builder','builder','idle',1,1),
                 ('over-j','p','over','over-e','Builder','builder','running',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
           VALUES('live-r','p','live-j','live',1,1),('idle-r','p','idle-j','exited',1,1),('over-r','p','over-j','live',1,1);",
    )
    .await;
    for (number, messages, notices) in [(31, 1, 1), (32, 1, 0), (33, 0, 0), (34, 0, 0)] {
        patch(
            &orch,
            SESSION,
            json!({ "issue": format!("cairn://p/prj/{number}") }),
        )
        .await
        .unwrap();
        let count = |sql: &'static str| {
            let db = orch.db.local.clone();
            async move { db.query_opt_i64(sql, ()).await.unwrap().unwrap() }
        };
        assert_eq!(
            count("SELECT COUNT(*) FROM messages WHERE channel_type='issue' AND content LIKE '%## Linear session%channels/linear/sessions/1`: Linear issue ENG-1%'").await,
            messages,
            "{number}"
        );
        assert_eq!(
            count("SELECT COUNT(*) FROM suppressed_wakes").await,
            notices,
            "{number}: only a running agent is given a notice"
        );
        sql(&orch, "DELETE FROM messages; DELETE FROM suppressed_wakes;").await;
    }
}
