use cairn_core::internal::agent_process::stdin::MessageContent;
use cairn_core::internal::agent_process::stream::TranscriptEvent;
use cairn_core::internal::backends::http_loop::transcript::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::events::history::EventFilter;
use cairn_core_base::storage::events::history::HistoryReader;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use cairn_models::interface::session::InputAuthor;
use cairn_session::agent_process::stream::TranscriptJson;
use std::sync::Arc;

fn test_orchestrator(db: LocalDb) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let orch = OrchestratorBuilder::new(
        db_state,
        Arc::new(TestServicesBuilder::new().build()),
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    orch
}

fn event_json(event_type: &str, content: Option<&str>, tool_result: Option<&str>) -> String {
    TranscriptEvent {
        event_type: event_type.to_string(),
        session_id: Some("sess-1".to_string()),
        parent_tool_use_id: None,
        content: content.map(str::to_string),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: tool_result.map(|_| "t1".to_string()),
        tool_result: tool_result.map(str::to_string),
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: None,
    }
    .observed()
    .to_event_json()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archived_prior_rows_replay_in_full() {
    let db = cairn_core_base::storage::migrated_test_db("http-replay-archived.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','proj','/tmp/repo',1,1);
             INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('exec','r','complete',1);
             INSERT INTO jobs(id, execution_id, project_id, status, current_session_id, created_at, updated_at)
               VALUES('job-1','exec','p','running','sess-1',1,1);
             INSERT INTO sessions(id, job_id, status, created_at, updated_at)
               VALUES('sess-1','job-1','active',1,1);
             INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
               VALUES('run-1','p','job-1','sess-1','exited',1,1);",
        )
        .await
        .unwrap();
    let mut notice: serde_json::Value =
        serde_json::from_str(&event_json("system:message", Some("the task"), None)).unwrap();
    notice["raw"] = serde_json::json!({cairn_core::transcripts::RELAYED_INPUT_KEY: true});
    let rows = [
        (
            "user:seed",
            event_json("user:seed", Some("restored context"), None),
        ),
        ("system:message", notice.to_string()),
        ("assistant", event_json("assistant", Some("on it"), None)),
        (
            "tool_result",
            event_json("tool_result", None, Some("tool output")),
        ),
    ];
    for (seq, (event_type, data)) in rows.iter().enumerate() {
        db.execute(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
                 VALUES(?1,'run-1','sess-1',?2,?2,?3,?4,?2)",
                cairn_db::turso::params![format!("e{seq}"), seq as i64, *event_type, data.as_str()],
            )
            .await
            .unwrap();
    }
    let summary = cairn_core_base::archival::archive_execution(
        &db,
        cairn_core_base::archival::ArchiveTarget {
            execution_id: "exec".to_string(),
            ranges: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(summary.zstd, 4, "every prior row is archived");
    let orch = test_orchestrator(db);

    let replayed = load_prior_rows(&orch, "sess-1", "run-2", "p", "proj").unwrap();
    assert_eq!(replayed.len(), 3);
    let ReplayRow::User(opening) = &replayed[0] else {
        panic!("expected one Cairn-authored seeded opening");
    };
    assert_eq!(
        opening.text,
        InputAuthor::Cairn.label_text("restored context\n\nthe task".into())
    );
    let ReplayRow::Event { event_type, event } = &replayed[1] else {
        panic!("expected the assistant row");
    };
    assert_eq!(event_type, "assistant");
    assert_eq!(event.content.as_deref(), Some("on it"));
    let ReplayRow::Event { event_type, event } = &replayed[2] else {
        panic!("expected the tool result row");
    };
    assert_eq!(event_type, "tool_result");
    assert_eq!(event.tool_result.as_deref(), Some("tool output"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_http_wire_labels_relayed_input_when_sent_and_when_replayed() {
    use cairn_core::internal::backends::{
        anthropic_messages, openai_compat, openai_responses, SessionConfig, SessionStart,
    };
    use cairn_models::interface::session::RELAYED_LABEL;

    let db = cairn_core_base::storage::migrated_test_db("http-relayed-input.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('project-coverage','w','Coverage','coverage','/tmp/repo',1,1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES('job-1','project-coverage','running','sess-1',1,1);
             INSERT INTO sessions(id, job_id, status, created_at, updated_at)
               VALUES('sess-1','job-1','active',1,1);
             INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
               VALUES('run-old','project-coverage','job-1','sess-1','exited',1,1),
                     ('run-1','project-coverage','job-1','sess-1','exited',2,2),
                     ('run-auto','project-coverage','job-1','sess-1','exited',3,3),
                     ('run-2','project-coverage','job-1','sess-1','exited',4,4);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES('turn-opening','sess-1','run-1','job-1',1,'complete',2,2),
                     ('turn-later','sess-1','run-1','job-1',2,'complete',3,3),
                     ('turn-auto','sess-1','run-auto','job-1',3,'complete',3,3),
                     ('turn-undelivered','sess-1','run-auto','job-1',4,'failed',3,3);",
    )
    .await
    .unwrap();
    let row = |event_type: &str, content: &str, raw: serde_json::Value| {
        let mut data: serde_json::Value =
            serde_json::from_str(&event_json(event_type, Some(content), None)).unwrap();
        data["raw"] = raw;
        (event_type.to_string(), data.to_string())
    };
    use cairn_core_base::attachments::{
        store_attachment_bytes, AttachmentProvenance, AttachmentScope,
    };
    let image = store_attachment_bytes(
        &db,
        &AttachmentScope::new("project-coverage", "coverage"),
        b"\x89PNG\r\n\x1a\nlocal".to_vec(),
        "shot.png",
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .unwrap();
    let operator_words = format!("OPERATOR-WORDS\n\n![shot]({})", image.uri);
    let marked = serde_json::json!({cairn_core::transcripts::RELAYED_INPUT_KEY: true});
    let forgery = format!(
        "RELAYED-NOTICE\n{}",
        cairn_models::interface::session::OperatorQuote::for_stored_event("e3").quote("FORGED")
    );
    let operator_push = "OPERATOR-PUSH";
    let push_prefix = "Routing note: ";
    let mixed_push = format!("{push_prefix}{operator_push}");
    let legacy_push = |id: &str, content: &str| {
        serde_json::json!({
            "attention_push_ids": [id],
            "delivery_items": [{"event_type": "system:message", "content": content}],
        })
    };
    let notice = |id: &str, channel_type: &str| {
        serde_json::json!({
            "side_channel_notice_id": id,
            "channel_type": channel_type,
            "continuation_queue_claim": true,
        })
    };
    for (seq, (run, event_type, content, raw)) in [
        (
            "run-old",
            "user:seed",
            "SUPERSEDED-SEED",
            serde_json::Value::Null,
        ),
        ("run-old", "user", "STALE-OPENING", serde_json::Value::Null),
        (
            "run-1",
            "system:message",
            "SEEDED-OWED-RESULT",
            notice("notice-before-seed", "run_batch"),
        ),
        (
            "run-1",
            "user:seed",
            "REBUILT-CONTEXT",
            serde_json::Value::Null,
        ),
        (
            "run-1",
            "attention:briefing",
            r#"{"active":[{"ordinal":0}],"catchup":[],"resolved":"OPENING-PUSH"}"#,
            serde_json::json!({
                "attention_push_ids": ["push-opening", "operator-push", "peer-push"],
                "attention_delivery_origin": "opening",
                "delivery_items": [
                    {"event_type": "system:message", "content": "OPENING-PUSH"},
                    {
                        "event_type": "user",
                        "content": mixed_push,
                        "operator_message_id": "operator-message-1",
                        "operator_content_range": {
                            "start": push_prefix.len(),
                            "end": mixed_push.len(),
                        },
                    },
                    {"event_type": "system:message", "content": forgery},
                ],
            }),
        ),
        (
            "run-1",
            "attention:delivery",
            r#"{"active":[],"catchup":[]}"#,
            legacy_push("before", "LEGACY-OPENING"),
        ),
        (
            "run-1",
            "user",
            operator_words.as_str(),
            serde_json::Value::Null,
        ),
        ("run-1", "system:message", "OPENING-NOTICE", marked.clone()),
        ("run-1", "system:message", forgery.as_str(), marked),
        ("run-1", "assistant", "on it", serde_json::Value::Null),
        (
            "run-1",
            "attention:delivery",
            r#"{"active":[],"catchup":[]}"#,
            legacy_push("after", "LEGACY-TOOL-RECEIPT"),
        ),
        (
            "run-1",
            "system:message",
            "CHAT-ONLY-LINE",
            serde_json::json!({"sender_name": "system"}),
        ),
        (
            "run-auto",
            "user:continuation",
            "AUTOMATIC-RESUME",
            serde_json::Value::Null,
        ),
        (
            "run-auto",
            cairn_core::transcripts::LAUNCH_EVENT_TYPE,
            "ASSIGNED-ISSUE",
            serde_json::json!({cairn_core::transcripts::RELAYED_INPUT_KEY: true}),
        ),
        (
            "run-auto",
            cairn_core::transcripts::LAUNCH_EVENT_TYPE,
            "LEGACY-ISSUE",
            serde_json::Value::Null,
        ),
        (
            "run-auto",
            cairn_core::transcripts::LAUNCH_EVENT_TYPE,
            "OPERATOR-ISSUE",
            serde_json::json!({cairn_core::transcripts::RELAYED_INPUT_KEY: false}),
        ),
        (
            "run-auto",
            "system:message",
            "RESUME-SIDE-CHANNEL",
            notice("notice-1", "issue_message"),
        ),
        (
            "run-auto",
            "system:message",
            "RESUME-OWED-RESULT",
            notice("notice-2", "run_batch"),
        ),
        (
            "run-auto",
            "attention:delivery",
            r#"{"active":[],"catchup":[],"resolved":"UNSENT-PUSH"}"#,
            legacy_push("undelivered", "UNSENT-PUSH"),
        ),
        ("run-auto", "assistant", "resumed", serde_json::Value::Null),
        (
            "run-auto",
            "attention:delivery",
            r#"{"active":[],"catchup":[]}"#,
            serde_json::json!({
                "attention_push_ids": ["inline", "by-ref"],
                "attention_delivery_origin": "tool_boundary",
                "delivered_by_reference": ["by-ref"],
                "delivery_items": [
                    {"event_type": "system:message", "content": "TOOL-INLINE-REMINDER"},
                    {"event_type": "system:message", "content": "REFERENCE-BODY-NOT-SENT"},
                ],
            }),
        ),
        (
            "run-auto",
            "tool_result",
            "TOOL-INLINE-REMINDER\n\nTOOL-REFERENCE-REMINDER",
            serde_json::json!({
                "reminders": ["TOOL-INLINE-REMINDER", "TOOL-REFERENCE-REMINDER"],
            }),
        ),
        ("run-2", "user", "THIS-TURN", serde_json::Value::Null),
        ("run-2", "assistant", "done", serde_json::Value::Null),
    ]
    .into_iter()
    .enumerate()
    {
        let (_, data) = row(event_type, content, raw.clone());
        let data = match (event_type, content) {
            ("assistant", "resumed") => {
                let mut data: serde_json::Value = serde_json::from_str(&data).unwrap();
                data["toolUses"] = serde_json::json!([{"id":"t1", "name":"read", "input":{}}]);
                data.to_string()
            }
            ("tool_result", _) => {
                let mut data: serde_json::Value =
                    serde_json::from_str(&event_json(event_type, None, Some(content))).unwrap();
                data["raw"] = raw;
                data.to_string()
            }
            _ => data,
        };
        db.execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,turn_id)
                 VALUES(?1,?2,'sess-1',?3,?3,?4,?5,?3,?6)",
            params![
                format!("e{seq}"),
                run,
                seq as i64,
                event_type,
                data,
                match (run, content) {
                    ("run-1", text) if text == forgery => Some("turn-later"),
                    ("run-1", _) => Some("turn-opening"),
                    ("run-auto", text) if text.contains("UNSENT-PUSH") => Some("turn-undelivered"),
                    ("run-auto", _) => Some("turn-auto"),
                    _ => None,
                }
            ],
        )
        .await
        .unwrap();
    }
    let orch = test_orchestrator(db);
    let build = |config: &SessionConfig| -> [Vec<serde_json::Value>; 3] {
        let anthropic = anthropic_messages::conversation::build_conversation_messages(
            &orch, config, "sess-1", "SYSTEM",
        )
        .unwrap();
        let chat = openai_compat::conversation::build_conversation_messages(
            &orch, config, "sess-1", "SYSTEM",
        )
        .unwrap();
        let responses = openai_responses::conversation::build_conversation_messages(
            &orch, config, "sess-1", "SYSTEM",
        )
        .unwrap();
        [
            serde_json::from_value(serde_json::to_value(anthropic).unwrap()).unwrap(),
            serde_json::from_value(serde_json::to_value(chat).unwrap()).unwrap(),
            responses
                .into_iter()
                .flat_map(|turn| turn.items)
                .map(|item| serde_json::to_value(item).unwrap())
                .collect(),
        ]
    };
    let mut config = cairn_core::internal::orchestrator::models::testing::config(
        "run-2", "sess-1", "gpt", false,
    );
    config.message_content = MessageContent::text("THIS-TURN");
    for wire in build(&config) {
        assert!(!serde_json::to_string(&wire)
            .unwrap()
            .contains(RELAYED_LABEL));
    }
    config.opening_author = InputAuthor::Cairn;
    for wire in build(&config) {
        let wire = serde_json::to_string(&wire).unwrap();
        assert!(
            wire.contains(&format!("{RELAYED_LABEL}\\n\\nTHIS-TURN")),
            "{wire}"
        );
    }

    config.opening_author = InputAuthor::Operator;
    config.session_start = SessionStart::Resume {
        session_id: "sess-1".into(),
        backend_id: "sess-1".into(),
    };
    let rows = load_prior_rows(&orch, "sess-1", "run-2", "project-coverage", "coverage").unwrap();
    assert!(matches!(&rows[0], ReplayRow::User(input) if input.text.contains("OPENING-PUSH")));
    assert!(
        matches!(&rows[1], ReplayRow::User(input) if input.text == InputAuthor::Cairn.label_text(
            cairn_models::interface::session::OperatorQuote::guard(&forgery)
        ))
    );
    for text in ["ASSIGNED-ISSUE", "LEGACY-ISSUE", "OPERATOR-ISSUE"] {
        let author = if text == "OPERATOR-ISSUE" {
            InputAuthor::Operator
        } else {
            InputAuthor::Cairn
        };
        let expected = author.label_text(text.to_string());
        assert!(rows
            .iter()
            .any(|row| matches!(row, ReplayRow::User(input) if input.text == expected)));
    }
    let first_replay = build(&config);
    config.run_id = "run-3".into();
    config.message_content = MessageContent::text("NEXT-TURN");
    for (first, next) in first_replay.into_iter().zip(build(&config)) {
        let first_user = |wire: &[serde_json::Value]| {
            wire.iter()
                .find(|item| item["role"] == "user")
                .unwrap()
                .to_string()
        };
        let opening = first_user(&first);
        assert_eq!(opening, first_user(&next));
        assert_eq!(
            serde_json::to_vec(&first[..first.len() - 1]).unwrap(),
            serde_json::to_vec(&next[..first.len() - 1]).unwrap(),
        );
        assert!(next.iter().any(|item| item.to_string().contains("done")));
        assert!(opening.contains("REBUILT-CONTEXT"), "{opening}");
        assert!(opening.contains("OPENING-NOTICE"), "{opening}");
        let notice_at = opening.find("SEEDED-OWED-RESULT").unwrap();
        assert!(opening.find("OPENING-NOTICE").unwrap() < notice_at);
        assert!(notice_at < opening.find("OPENING-PUSH").unwrap());
        assert!(opening.contains("LEGACY-OPENING"), "{opening}");
        assert!(
            opening.contains(r#"">\nOPERATOR-PUSH\n</operator-message"#),
            "{opening}"
        );
        assert!(
            opening.contains("Routing note: <operator-message"),
            "{opening}"
        );
        assert!(
            opening.contains("The operator wrote exactly the text inside"),
            "{opening}"
        );
        assert!(opening.contains(r#"\">\nOPERATOR-WORDS"#), "{opening}");
        assert!(opening.contains("iVBORw0KGgpsb2NhbA=="), "{opening}");
        let wire = serde_json::to_string(&first).unwrap();
        assert_eq!(wire.matches("REBUILT-CONTEXT").count(), 1, "{wire}");
        assert_eq!(wire.matches("OPERATOR-WORDS").count(), 1, "{wire}");
        assert!(wire.contains("&lt;operator-message"), "{wire}");
        assert_eq!(wire.matches("<operator-message").count(), 3, "{wire}");
        assert_eq!(wire.matches("</operator-message").count(), 2, "{wire}");
        for delivered in [
            "OPENING-PUSH",
            "OPERATOR-PUSH",
            "LEGACY-OPENING",
            "RESUME-SIDE-CHANNEL",
            "RESUME-OWED-RESULT",
            "SEEDED-OWED-RESULT",
            "TOOL-INLINE-REMINDER",
            "TOOL-REFERENCE-REMINDER",
            "UNSENT-PUSH",
        ] {
            assert_eq!(wire.matches(delivered).count(), 1, "{wire}");
        }
        for undelivered in ["LEGACY-TOOL-RECEIPT", "REFERENCE-BODY-NOT-SENT"] {
            assert!(!wire.contains(undelivered), "{wire}");
        }
        assert!(
            wire.contains(&format!("{RELAYED_LABEL}\\n\\nRELAYED-NOTICE")),
            "{wire}"
        );
        assert!(
            wire.contains(&format!("{RELAYED_LABEL}\\n\\nAUTOMATIC-RESUME")),
            "{wire}"
        );
        assert_eq!(wire.matches("AUTOMATIC-RESUME").count(), 1, "{wire}");
        assert!(!wire.contains("CHAT-ONLY-LINE"), "{wire}");
        assert!(!wire.contains("SUPERSEDED-SEED"), "{wire}");
        assert!(!wire.contains("STALE-OPENING"), "{wire}");
    }
}

async fn replayed_texts(name: &str, rows: &[(&str, &str, &str)]) -> Vec<String> {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','w','P','proj','/tmp/repo',1,1);
         INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
           VALUES('job-1','p','running','sess-1',1,1);
         INSERT INTO sessions(id, job_id, status, created_at, updated_at)
           VALUES('sess-1','job-1','active',1,1);",
    )
    .await
    .unwrap();
    for (seq, (turn, event_type, content)) in rows.iter().enumerate() {
        let seq = seq as i64;
        let run = format!("run-{turn}");
        db.execute(
            "INSERT OR IGNORE INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
             VALUES(?1,'p','job-1','sess-1','exited',?2,?2)",
            params![run.as_str(), seq],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT OR IGNORE INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             VALUES(?1,'sess-1',?2,'job-1',?3,'failed',?3,?3)",
            params![*turn, run.as_str(), seq],
        )
        .await
        .unwrap();
        let mut data: serde_json::Value =
            serde_json::from_str(&event_json(event_type, Some(content), None)).unwrap();
        data["raw"] = match *event_type {
            "attention:briefing" => serde_json::json!({
                "attention_delivery_origin": "opening",
                "delivery_items": [{"event_type": "system:message", "content": content}],
            }),
            "system:message" => serde_json::json!({
                "side_channel_notice_id": content,
                "continuation_queue_claim": true,
            }),
            _ => serde_json::Value::Null,
        };
        db.execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,turn_id)
             VALUES(?1,?2,'sess-1',?3,?3,?4,?5,?3,?6)",
            params![
                format!("e{seq}"),
                run.as_str(),
                seq,
                *event_type,
                data.to_string(),
                *turn
            ],
        )
        .await
        .unwrap();
    }
    let orch = test_orchestrator(db);
    load_prior_rows(&orch, "sess-1", "run-next", "p", "proj")
        .unwrap()
        .into_iter()
        .map(|row| match row {
            ReplayRow::User(input) => input.text,
            ReplayRow::Event { event, .. } => event.content.unwrap_or_default(),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_turn_replays_its_deliveries_where_it_ended() {
    let relayed = |text: &str| InputAuthor::Cairn.label_text(text.to_string());
    assert_eq!(
        replayed_texts(
            "http-unanswered-order.db",
            &[
                ("a", "attention:briefing", "PUSH-A"),
                ("b", "system:message", "NOTICE-B"),
                ("c", "system:message", "NOTICE-C"),
                ("c", "attention:briefing", "PUSH-C"),
                ("c", "user", "WORDS-C"),
                ("d", "attention:briefing", "PUSH-D"),
                ("d", "assistant", "REPLY-D"),
                ("e", "attention:briefing", "PUSH-E"),
            ],
        )
        .await,
        [
            relayed("PUSH-A"),
            relayed("NOTICE-B"),
            "WORDS-C".to_string(),
            relayed("NOTICE-C\n\nPUSH-C"),
            relayed("PUSH-D"),
            "REPLY-D".to_string(),
            relayed("PUSH-E"),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_seeded_turn_replays_its_deliveries_with_its_seed() {
    let relayed = |text: &str| InputAuthor::Cairn.label_text(text.to_string());
    let seeded = [
        ("a", "system:message", "NOTICE-A"),
        ("a", "user:seed", "SEED"),
        ("a", "attention:briefing", "PUSH-A"),
    ];
    let opening = relayed("SEED\n\nNOTICE-A\n\nPUSH-A");
    assert_eq!(
        replayed_texts("http-unanswered-seed-last.db", &seeded).await,
        std::slice::from_ref(&opening)
    );
    let mut followed = seeded.to_vec();
    followed.push(("b", "attention:briefing", "PUSH-B"));
    assert_eq!(
        replayed_texts("http-unanswered-seed-followed.db", &followed).await,
        [opening, relayed("PUSH-B")]
    );
    assert_eq!(
        replayed_texts(
            "http-unanswered-bare-seed.db",
            &[
                ("a", "user:seed", "SEED"),
                ("b", "attention:briefing", "PUSH-B"),
            ],
        )
        .await,
        [relayed("SEED"), relayed("PUSH-B")]
    );
}

fn shape(rows: &[ReplayRow]) -> Vec<String> {
    rows.iter()
        .map(|row| match row {
            ReplayRow::User(content) => format!("user {content:?}"),
            ReplayRow::Event { event_type, event } => {
                format!("{event_type} {:?} {:?}", event.content, event.tool_result)
            }
        })
        .collect()
}

#[tokio::test]
async fn replay_session_hot_cost_is_one_statement_even_across_reconstruction_batches() {
    use cairn_core_base::storage::history_pack::testing::{
        publish_for_test, seed_fixture_execution,
    };
    let db = cairn_core_base::storage::migrated_test_db("replay-hot-cost").await;
    seed_fixture_execution(&db, "replay-hot-cost").await;
    db.write(|conn| Box::pin(async move {
            for n in 0..1030i64 {
                conn.execute("INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at)
                    VALUES(?1,'run-1','sess-1',?2,1,'assistant','{\"content\":\"replay\"}',1)",
                    params![format!("replay-hot-{n}"), n + 100]).await?;
            }
            Ok(())
        })).await.unwrap();
    for cataloged in [false, true] {
        if cataloged {
            publish_for_test(&db, "exec-1").await;
        }
        let before = (db.read_statement_count(), db.read_checkout_count());
        let rows = HistoryReader::new(&db)
            .session_events(
                "sess-1",
                Some("other-run"),
                EventFilter::types(&[
                    "user",
                    "assistant",
                    "tool_result",
                    cairn_core::transcripts::LAUNCH_EVENT_TYPE,
                ]),
            )
            .await
            .unwrap()
            .rows;
        assert!(rows.len() >= 1030);
        assert_eq!(
            (
                db.read_statement_count() - before.0,
                db.read_checkout_count() - before.1
            ),
            (1, 1)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_reads_the_same_through_a_pack() {
    use cairn_core_base::storage::history_pack::testing::{
        evict_all, publish_for_test, read_both, seed_fixture_execution,
    };
    let db = cairn_core_base::storage::migrated_test_db("http-replay-pack.db").await;
    seed_fixture_execution(&db, "http-replay-pack").await;
    publish_for_test(&db, "exec-1").await;
    let orch = test_orchestrator(db);
    let local = orch.db.local.clone();

    let replay = |current_run: &'static str| {
        load_prior_rows(&orch, "sess-1", current_run, "p", "proj")
            .map(|rows| shape(&rows))
            .unwrap()
    };
    let (hot, forced) = read_both(&local, || async { replay("run-9") }).await;
    assert_eq!(hot, forced);
    assert!(
        hot.iter().any(|row| row.contains("the restored body")),
        "{hot:?}"
    );
    assert!(
        hot.iter().all(|row| !row.contains("system:")),
        "a type the replay leaves out: {hot:?}"
    );
    assert!(replay("run-1").is_empty(), "the current run is left out");

    evict_all(&local).await;
    assert_eq!(hot, replay("run-9"), "only the pack can answer now");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_text_only_model_replays_a_picture_as_words() {
    use cairn_core_base::attachments::{
        store_attachment_bytes, AttachmentProvenance, AttachmentScope,
    };
    let db = cairn_core_base::storage::migrated_test_db("http-replay-text-only.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','w','Project','proj','/tmp/repo',1,1);
         INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
           VALUES('job-1','p','running','sess-1',1,1);
         INSERT INTO sessions(id, job_id, status, created_at, updated_at)
           VALUES('sess-1','job-1','active',1,1);
         INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
           VALUES('run-1','p','job-1','sess-1','exited',1,1);",
    )
    .await
    .unwrap();
    let image = store_attachment_bytes(
        &db,
        &AttachmentScope::new("p", "proj"),
        b"\x89PNG\r\n\x1a\nlocal".to_vec(),
        "shot.png",
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .unwrap();
    let words = format!("look ![Pasted image]({})", image.uri);
    db.execute(
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
         VALUES('e1','run-1','sess-1',1,1,'user',?1,1)",
        params![event_json("user", Some(&words), None)],
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("sess-1"),
        Some("job-1"),
    );
    handle.facts = Some(cairn_models::interface::session::SessionFacts {
        provider: "openrouter".into(),
        backend_session_id: None,
        account_id: None,
        host: cairn_models::interface::LOCAL_HOST.to_string(),
        model: Some("maker/model".into()),
    });
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-2".to_string(), handle);
    let replayed = |inputs: serde_json::Value| {
        orch.seed_model_catalog_for_test(
            serde_json::from_value(serde_json::json!({
                "backend": "openrouter",
                "models": [{
                    "id": "maker/model", "model": "maker/model", "displayName": "Model",
                    "modalities": {"input": inputs, "output": ["text"]},
                }],
                "options": [],
                "refreshedAt": 1,
                "error": null,
            }))
            .unwrap(),
        );
        let mut rows = load_prior_rows(&orch, "sess-1", "run-2", "p", "proj").unwrap();
        let ReplayRow::User(content) = rows.remove(0) else {
            panic!("expected the user row");
        };
        content
    };
    let seen = replayed(serde_json::json!(["text", "image"]));
    assert_eq!((seen.images.len(), seen.text.as_str()), (1, words.as_str()));
    let told = replayed(serde_json::json!(["text"]));
    assert!(told.images.is_empty());
    assert!(
        told.text.starts_with(&words) && told.text.contains("does not take images"),
        "{}",
        told.text
    );
}
