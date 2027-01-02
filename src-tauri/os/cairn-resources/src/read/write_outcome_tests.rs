use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::RenderedResource;

use super::produce::produce_cairn_resource;
use cairn_common::protocol::DispatchOrigin;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Arc;

const NODE: &str = "cairn://p/prj/2/1/builder";
const SETTLED: &str = r#"{"applied":[{"index":0,"target":"cairn:~/todos","mode":"append","kind":"resource","summary":"todo settled-marker"}]}"#;
const CHECKPOINT: &str = r#"{"applied":[{"index":0,"target":"cairn:~/todos","mode":"append","kind":"resource","summary":"todo checkpoint-marker"}]}"#;

async fn orch() -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(
        tempfile::tempdir().unwrap().keep().join("write-outcome.db"),
    )
    .await
    .unwrap();
    let pending = format!(
        "{}\n{CHECKPOINT}",
        cairn_core::internal::callback::write_replay::RESOURCE_PENDING
    );
    let descriptor = r#"[["cairn:~/todos","append"],["file:src/unconfirmed.rs","patch"]]"#;
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)".to_string(),
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)".to_string(),
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',2,'T','active',1,1)".to_string(),
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)".to_string(),
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j','e','i','p','running','builder','Builder',1,1)".to_string(),
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j2','e','i','p','running','other','Other',1,1)".to_string(),
        "INSERT INTO runs (id, job_id, issue_id, session_id, created_at, updated_at) VALUES ('run','j','i','sess',1,1)".to_string(),
        "INSERT INTO runs (id, job_id, issue_id, session_id, created_at, updated_at) VALUES ('run2','j2','i','sess2',1,1)".to_string(),
        format!("INSERT INTO write_replay_ledger (run_id, tool_use_id, report, created_at, callback_id) VALUES ('run','toolu_settled','{SETTLED}',1,'cb-settled')"),
        format!("INSERT INTO write_replay_ledger (run_id, tool_use_id, report, created_at, callback_id, descriptor) VALUES ('run','toolu_pending','{pending}',2,'cb-pending','{descriptor}')"),
        format!("INSERT INTO write_replay_ledger (run_id, tool_use_id, report, created_at, callback_id) VALUES ('run2','toolu_other','{SETTLED}',3,'cb-other')"),
    ] {
        local.execute(&sql, ()).await.unwrap();
    }
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::test_support::test_surface_ports(),
    )
    .build()
}

fn request(origin: Option<DispatchOrigin>) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin,
    }
}

async fn read(orch: &Orchestrator, uri: &str) -> RenderedResource {
    produce_cairn_resource(orch, &request(None), uri).await
}

#[tokio::test]
async fn a_write_outcome_reads_by_callback_id_then_tool_use_id_within_its_job() {
    let orch = orch().await;
    for id in ["cb-settled", "toolu_settled"] {
        let uri = format!("{NODE}/writes/{id}");
        let read = read(&orch, &uri).await;
        assert!(!read.failed, "{uri}: {}", read.content);
        assert!(
            read.content.starts_with(&format!("# {uri}\n\nsettled\n")),
            "{}",
            read.content
        );
        assert!(
            read.content.contains("todo settled-marker"),
            "{}",
            read.content
        );
    }

    let pending = read(&orch, &format!("{NODE}/writes/cb-pending")).await;
    assert!(!pending.failed, "{}", pending.content);
    let body = &pending.content;
    assert!(
        body.contains(
            "in progress or interrupted: Cairn has recorded the call but not its final outcome"
        ),
        "{body}"
    );
    assert!(body.contains("todo checkpoint-marker"), "{body}");
    assert!(
        body.contains("- item 1: patch `file:src/unconfirmed.rs`"),
        "{body}"
    );
    assert!(
        !body.contains("- item 0:"),
        "a checkpointed item is not unconfirmed: {body}"
    );

    for id in ["cb-other", "toolu_other", "never-used"] {
        let missing = read(&orch, &format!("{NODE}/writes/{id}")).await;
        assert!(missing.failed, "{id}: {}", missing.content);
        assert!(
            missing.content.contains(crate::node::NO_WRITE_OUTCOME),
            "{id}: {}",
            missing.content
        );
    }
    let owner = read(&orch, "cairn://p/prj/2/1/other/writes/cb-other").await;
    assert!(!owner.failed, "{}", owner.content);

    orch.db
        .local
        .execute("DELETE FROM runs WHERE id = 'run'", ())
        .await
        .unwrap();
    let gone = read(&orch, &format!("{NODE}/writes/cb-settled")).await;
    assert!(
        gone.content.contains(crate::node::NO_WRITE_OUTCOME),
        "{}",
        gone.content
    );
}

#[tokio::test]
async fn a_row_from_before_the_outcome_alias_reads_at_its_tool_use_id() {
    let orch = orch().await;
    let pending = format!(
        "{}\n{CHECKPOINT}",
        cairn_core::internal::callback::write_replay::RESOURCE_PENDING
    );
    orch.db
        .local
        .execute(
            "INSERT INTO write_replay_ledger (run_id, tool_use_id, report, created_at, input_digest)
                 VALUES ('run','toolu_legacy',?1,4,'digest'), ('run','toolu_legacy_pending',?2,5,NULL)",
            cairn_db::turso::params![SETTLED, pending],
        )
        .await
        .unwrap();
    let uri = format!("{NODE}/writes/toolu_legacy");
    let settled = read(&orch, &uri).await;
    assert!(!settled.failed, "{}", settled.content);
    assert!(
        settled
            .content
            .starts_with(&format!("# {uri}\n\nsettled\n")),
        "{}",
        settled.content
    );
    assert!(settled.content.contains("todo settled-marker"));

    let pending = read(&orch, &format!("{NODE}/writes/toolu_legacy_pending")).await;
    assert!(!pending.failed, "{}", pending.content);
    assert!(
        pending.content.contains("in progress or interrupted"),
        "{}",
        pending.content
    );
    assert!(pending.content.contains("todo checkpoint-marker"));
}

#[tokio::test]
async fn an_unverified_run_less_reader_meets_the_transcript_s_policy() {
    let orch = orch().await;
    for sql in [
        "INSERT INTO turns (id, session_id, run_id, sequence, created_at, updated_at) VALUES ('turn-1','sess','run',1,1,1)",
        "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at, turn_id) VALUES ('ev-1','run',1,1,'user','{\"content\":\"hi\"}',1,'turn-1')",
    ] {
        orch.db.local.execute(sql, ()).await.unwrap();
    }
    let unverified = request(Some(DispatchOrigin::UnverifiedLocal));
    for (chat, write) in [
        (format!("{NODE}/chat"), format!("{NODE}/writes/cb-settled")),
        (
            "cairn:~/chat".to_string(),
            "cairn:~/writes/cb-settled".to_string(),
        ),
    ] {
        let chat = produce_cairn_resource(&orch, &unverified, &chat).await;
        let write_read = produce_cairn_resource(&orch, &unverified, &write).await;
        assert_eq!(
            chat.failed, write_read.failed,
            "{write}: {} / {}",
            chat.content, write_read.content
        );
    }
    let home_chat = produce_cairn_resource(&orch, &unverified, "cairn:~/chat").await;
    assert!(home_chat.failed, "{}", home_chat.content);
    let home = produce_cairn_resource(&orch, &unverified, "cairn:~/writes/cb-settled").await;
    assert!(home.failed, "{}", home.content);
    assert!(
        !home.content.contains("settled-marker"),
        "a refused reader sees nothing of the report: {}",
        home.content
    );
}
