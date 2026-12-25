use cairn_core::internal::agent_process::stream::TranscriptEvent;
use cairn_core::internal::backends::openai_compat::conversation::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_session::agent_process::stream::TranscriptJson;
use std::sync::Arc;

fn test_orchestrator(db: LocalDb) -> Orchestrator {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    orch
}

async fn seed_prior_run(db: &LocalDb, launch_type: &str) {
    db.execute_script(
        "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','w','Project','proj','/tmp/repo',1,1);
            INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
              VALUES('job-1','p','running','sess-1',1,1);
            INSERT INTO sessions(id, job_id, status, created_at, updated_at)
              VALUES('sess-1','job-1','active',1,1);
            INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
              VALUES('run-1','p','job-1','sess-1','exited',1,1);
            ",
    )
    .await
    .unwrap();
    let event_data = |event_type: &str, content: &str| {
        TranscriptEvent {
            event_type: event_type.to_string(),
            session_id: Some("sess-1".to_string()),
            parent_tool_use_id: None,
            content: Some(content.to_string()),
            thinking: None,
            tool_name: None,
            tool_input: None,
            tool_uses: None,
            tool_use_id: None,
            tool_result: None,
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        }
        .observed()
        .to_event_json()
    };
    let launch = event_data(launch_type, THE_TASK);
    let reply = event_data("assistant", "on it");
    let launch_type = launch_type.to_string();
    db.write(move |conn| {
            let launch = launch.clone();
            let reply = reply.clone();
            let launch_type = launch_type.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
                     VALUES('e1','run-1','sess-1',0,1,?1,?2,1)",
                    cairn_db::turso::params![launch_type.as_str(), launch.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
                     VALUES('e2','run-1','sess-1',1,2,'assistant',?1,2)",
                    cairn_db::turso::params![reply.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

const THE_TASK: &str = "Fix the panic in the CLI logger before touching anything else.";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_run_replays_the_launch_prompt_it_was_started_on() {
    for launch_type in ["user", cairn_core::transcripts::LAUNCH_EVENT_TYPE] {
        let db = cairn_core_base::storage::migrated_test_db("openai-compat-replay.db").await;
        seed_prior_run(&db, launch_type).await;
        let orch = test_orchestrator(db);

        let replayed = load_prior_chat_messages(&orch, "sess-1", "run-2", "p", "proj").unwrap();

        assert_eq!(
            replayed.len(),
            2,
            "expected the launch prompt and the reply ({launch_type}): {replayed:?}"
        );
        assert_eq!(replayed[0].role, "user", "({launch_type})");
        assert!(
            format!("{:?}", replayed[0].content).contains(THE_TASK),
            "a rebuilt conversation must still state the task ({launch_type}): {replayed:?}"
        );
        assert_eq!(replayed[1].role, "assistant", "({launch_type})");
    }
}
