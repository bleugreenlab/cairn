use crate::agent_process::stdin::MessageContent;
use crate::agent_process::stream::TranscriptEvent;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::events::history::{EventFilter, HistoryReader};
use cairn_core_base::storage::run_db_blocking;
use cairn_models::interface::session::InputAuthor;

pub(in crate::backends) enum ReplayRow {
    User(MessageContent),
    Event {
        event_type: String,
        event: Box<cairn_models::wire::ReplayEvent>,
    },
}

pub(in crate::backends) fn load_prior_rows(
    orch: &Orchestrator,
    session_id: &str,
    current_run_id: &str,
    project_id: &str,
    project_key: &str,
) -> Result<Vec<ReplayRow>, String> {
    let session_id = session_id.to_string();
    let current_run_id = current_run_id.to_string();
    let project_id = project_id.to_string();
    let project_key = project_key.to_string();
    run_db_blocking(|| async move {
        let session_db = cairn_core_base::projects::crud::owning_db(&orch.db, &project_id).await?;
        let rows = HistoryReader::new(&session_db)
            .session_events(
                &session_id,
                Some(&current_run_id),
                EventFilter::types(&[
                    "user",
                    "assistant",
                    "tool_result",
                    crate::transcripts::LAUNCH_EVENT_TYPE,
                    crate::transcripts::RELAYED_EVENT_TYPE,
                ]),
            )
            .await
            .map_err(|error| error.to_string())?
            .rows;
        let mut out = Vec::new();
        for row in rows {
            let stored = row.event;
            let event_type = stored.event_type;
            let Ok(event) = serde_json::from_str::<TranscriptEvent>(&stored.data) else {
                continue;
            };
            let relayed = crate::transcripts::is_relayed_input(event.raw.as_ref());
            if event_type == crate::transcripts::RELAYED_EVENT_TYPE && !relayed {
                continue;
            }
            if relayed
                || event_type == "user"
                || event_type == crate::transcripts::LAUNCH_EVENT_TYPE
            {
                let Some(text) = event.content.filter(|text| !text.trim().is_empty()) else {
                    continue;
                };
                let author = if relayed {
                    InputAuthor::Cairn
                } else {
                    InputAuthor::Operator
                };
                let resolved = crate::agent_process::stdin::resolve_stable_images(
                    &orch.db,
                    &project_id,
                    &project_key,
                    text,
                )
                .await?;
                out.push(ReplayRow::User(
                    author.labelled(&resolved.content).into_owned(),
                ));
            } else {
                out.push(ReplayRow::Event {
                    event_type,
                    event: Box::new(event.into()),
                });
            }
        }
        Ok::<_, String>(out)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use cairn_db::turso::params;
    use cairn_session::agent_process::stream::TranscriptJson;
    use std::sync::Arc;

    fn test_orchestrator(db: LocalDb) -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        OrchestratorBuilder::new(
            db_state,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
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
        let rows = [
            ("user", event_json("user", Some("the task"), None)),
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
        assert_eq!(summary.zstd, 3, "every prior row is archived");
        let orch = test_orchestrator(db);

        let replayed = load_prior_rows(&orch, "sess-1", "run-2", "p", "proj").unwrap();
        assert_eq!(replayed.len(), 3);
        assert!(matches!(&replayed[0], ReplayRow::User(_)));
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
        use crate::backends::{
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
               VALUES('run-1','project-coverage','job-1','sess-1','exited',1,1);",
        )
        .await
        .unwrap();
        let row = |event_type: &str, content: &str, raw: serde_json::Value| {
            let mut data: serde_json::Value =
                serde_json::from_str(&event_json(event_type, Some(content), None)).unwrap();
            data["raw"] = raw;
            (event_type.to_string(), data.to_string())
        };
        let marked = serde_json::json!({crate::transcripts::RELAYED_INPUT_KEY: true});
        for (seq, (event_type, data)) in [
            row("user", "OPERATOR-WORDS", serde_json::Value::Null),
            row("assistant", "on it", serde_json::Value::Null),
            row("system:message", "RELAYED-NOTICE", marked),
            row(
                "system:message",
                "CHAT-ONLY-LINE",
                serde_json::json!({"sender_name": "system"}),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            db.execute(
                "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at)
                 VALUES(?1,'run-1','sess-1',?2,?2,?3,?4,?2)",
                params![format!("e{seq}"), seq as i64, event_type, data],
            )
            .await
            .unwrap();
        }
        let orch = test_orchestrator(db);
        let build = |config: &SessionConfig| -> [String; 3] {
            [
                format!(
                    "{:?}",
                    anthropic_messages::conversation::build_conversation_messages(
                        &orch, config, "sess-1", "SYSTEM"
                    )
                    .unwrap()
                ),
                format!(
                    "{:?}",
                    openai_compat::conversation::build_conversation_messages(
                        &orch, config, "sess-1", "SYSTEM"
                    )
                    .unwrap()
                ),
                format!(
                    "{:?}",
                    openai_responses::conversation::build_conversation_messages(
                        &orch, config, "sess-1", "SYSTEM"
                    )
                    .unwrap()
                ),
            ]
        };
        let mut config =
            crate::orchestrator::launch_coverage_tests::config("run-2", "sess-1", "gpt", false);
        config.message_content = MessageContent::text("THIS-TURN");
        for wire in build(&config) {
            assert!(!wire.contains(RELAYED_LABEL), "{wire}");
        }
        config.opening_author = InputAuthor::Cairn;
        for wire in build(&config) {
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
        for wire in build(&config) {
            assert!(wire.contains("OPERATOR-WORDS"), "{wire}");
            assert!(
                wire.contains(&format!("{RELAYED_LABEL}\\n\\nRELAYED-NOTICE")),
                "{wire}"
            );
            assert_eq!(wire.matches(RELAYED_LABEL).count(), 1, "{wire}");
            assert!(!wire.contains("CHAT-ONLY-LINE"), "{wire}");
        }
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
                        crate::transcripts::LAUNCH_EVENT_TYPE,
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
}
