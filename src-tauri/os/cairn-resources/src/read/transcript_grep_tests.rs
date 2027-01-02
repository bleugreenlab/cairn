use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

use super::produce::produce_cairn_resource;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use std::sync::Arc;

const NODE: &str = "cairn://p/prj/2/1/builder";
const COMMAND_TOKEN: &str = "force-with-lease";
const RESULT_TOKEN: &str = "10992";

async fn orch(with_prior_launch: bool) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(
        tempfile::tempdir()
            .unwrap()
            .keep()
            .join("transcript-grep.db"),
    )
    .await
    .unwrap();
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',2,'T','active',1,1)",
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j','e','i','p','running','builder','Builder',1,1)",
    ] {
        local.execute(sql, ()).await.unwrap();
    }
    if with_prior_launch {
        local.execute(
            "INSERT INTO runs (id, job_id, issue_id, session_id, created_at, updated_at) VALUES ('run-0','j','i','sess',0,0)",
            (),
        ).await.unwrap();
    }
    for sql in [
        "INSERT INTO runs (id, job_id, issue_id, session_id, created_at, updated_at) VALUES ('run','j','i','sess',1,1)",
        "INSERT INTO turns (id, session_id, run_id, sequence, created_at, updated_at) VALUES ('turn-1','sess','run',1,1,1)",
    ] {
        local.execute(sql, ()).await.unwrap();
    }
    let assistant = serde_json::json!({
        "content": "Pushing the merged protocol file.",
        "toolUses": [{
            "id": "tu-1",
            "name": "mcp__cairn__run",
            "input": { "commands": [{
                "description": "three-way merge protocol file",
                "interpreter": "python",
                "code": "import subprocess\nsubprocess.run(['git', 'push', '--force-with-lease'])\n",
            }]},
        }],
    });
    let result = serde_json::json!({
        "toolUseId": "tu-1",
        "toolName": "mcp__cairn__run",
        "toolResult": "=== run three-way merge protocol file ===\nPR head moved: tursodatabase/turso#10992\nExit code: 0",
    });
    let user = serde_json::json!({ "content": "Merge and push the protocol file." });
    for (seq, kind, data) in [
        (1_i64, "user", user),
        (2, "assistant", assistant),
        (3, "tool_result", result),
    ] {
        local
            .execute(
                "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at, turn_id) VALUES (?1, 'run', ?2, ?2, ?3, ?4, ?2, 'turn-1')",
                (format!("ev-{seq}"), seq, kind, data.to_string()),
            )
            .await
            .unwrap();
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

fn request() -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
    }
}

#[tokio::test]
async fn grep_on_a_transcript_finds_what_a_call_ran_and_received_under_its_row() {
    let orch = orch(false).await;
    let request = request();

    let digest = produce_cairn_resource(&orch, &request, &format!("{NODE}/chat")).await;
    assert!(
        digest.content.contains("run three-way merge protocol file"),
        "{}",
        digest.content
    );
    for token in [COMMAND_TOKEN, RESULT_TOKEN] {
        assert!(!digest.content.contains(token), "{}", digest.content);
    }

    let turn = produce_cairn_resource(
        &orch,
        &request,
        &format!("{NODE}/chat/turn/1?messages=full&latest=true&offset=-30"),
    )
    .await;
    assert!(
        turn.content
            .contains("**User:** Merge and push the protocol file."),
        "{}",
        turn.content
    );

    let refused = produce_cairn_resource(
        &orch,
        &request,
        &format!("{NODE}/chat/turn/1?messages=full&since=1&diffs=true"),
    )
    .await;
    assert!(
        refused.content.contains(
            "Query parameters are not supported on node chat turn resources: since, diffs"
        ),
        "{}",
        refused.content
    );

    for surface in ["chat", "chat/turn/1"] {
        for (token, field, line) in [
            (
                COMMAND_TOKEN,
                "  input:",
                "subprocess.run(['git', 'push', '--force-with-lease'])",
            ),
            (
                RESULT_TOKEN,
                "  result:",
                "PR head moved: tursodatabase/turso#10992",
            ),
        ] {
            let uri = format!("{NODE}/{surface}?grep={token}&messages=full&latest=false");
            let found = produce_cairn_resource(&orch, &request, &uri).await;
            let body = &found.content;
            assert_eq!(found.match_count, Some(1), "{uri}: {body}");
            assert_eq!(found.grep_shown, None, "{uri}: {body}");

            let row = body
                .find("· run three-way merge protocol file")
                .unwrap_or_else(|| panic!("{uri} renders the call's row: {body}"));
            let label = body
                .find(&format!("\n{field}\n"))
                .unwrap_or_else(|| panic!("{uri} labels the field: {body}"));
            let hit = body
                .lines()
                .find(|rendered| rendered.contains(token))
                .unwrap_or_else(|| panic!("{uri} renders the matching line: {body}"));
            let numbered = hit
                .strip_prefix("    ")
                .unwrap_or_else(|| panic!("{uri} indents the line under its field: {body}"));
            let text = numbered.trim_start_matches(|ch: char| ch.is_ascii_digit());
            assert_eq!(text, format!(":{line}"), "{uri}: {body}");
            assert!(
                row < label && label < body.find(hit).unwrap(),
                "{uri}: row, then field, then line: {body}"
            );
        }
    }
}

#[tokio::test]
async fn a_transcript_grep_counts_every_match_and_never_reports_a_failure_as_zero() {
    let orch = orch(false).await;
    let request = request();

    let capped = produce_cairn_resource(
        &orch,
        &request,
        &format!("{NODE}/chat?grep=run&head_limit=1"),
    )
    .await;
    assert_eq!(capped.match_count, Some(2), "{}", capped.content);
    assert_eq!(capped.grep_shown, Some(1), "{}", capped.content);

    let absent =
        produce_cairn_resource(&orch, &request, &format!("{NODE}/chat?grep=never-ran")).await;
    assert_eq!(absent.match_count, Some(0));

    let missing =
        produce_cairn_resource(&orch, &request, &format!("{NODE}/chat/turn/9?grep=run")).await;
    assert_eq!(missing.match_count, None, "{}", missing.content);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turnless_launch_error_renders_in_sequence_position() {
    const CAUSE: &str = "Failed to start Claude: spawn refused by fixture";
    let orch = orch(true).await;
    let writer = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::session::insert_error_event(
            &writer,
            "run-0",
            Some("sess"),
            CAUSE,
        );
    })
    .await
    .unwrap();
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM events WHERE run_id='run-0' AND event_type='system:error' AND turn_id IS NULL",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
        Some(1),
        "no turn was admitted, so none is stamped"
    );

    let digest = produce_cairn_resource(&orch, &request(), &format!("{NODE}/chat")).await;
    let body = &digest.content;
    let error = body
        .find(CAUSE)
        .unwrap_or_else(|| panic!("the turn-less error renders: {body}"));
    assert_eq!(
        body.matches("## Turn 1").count(),
        1,
        "the turn-less block claims no turn's number: {body}"
    );
    let turn = body
        .find("## Turn 1")
        .unwrap_or_else(|| panic!("turn 1 renders: {body}"));
    assert!(
        error < turn,
        "the error precedes the later run's turn: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_warm_runs_admission_failure_is_not_stamped_onto_its_completed_turn() {
    const CAUSE: &str =
        "Codex native goal turn p2 could not enter Cairn's turn lifecycle: fixture refusal";
    let orch = orch(false).await;
    orch.db
        .local
        .execute("UPDATE turns SET state='complete' WHERE id='turn-1'", ())
        .await
        .unwrap();
    let writer = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::session::insert_error_event(
            &writer,
            "run",
            Some("sess"),
            CAUSE,
        );
    })
    .await
    .unwrap();
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM events WHERE event_type='system:error' AND turn_id IS NULL",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
        Some(1),
        "the completed turn is not the one that failed"
    );
}
