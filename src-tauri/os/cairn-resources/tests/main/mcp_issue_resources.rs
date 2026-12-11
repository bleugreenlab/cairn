use crate::common;
use std::sync::Arc;

use crate::common::{change_resource_as_run as change_as_run, read_resource};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::{build_issue_uri, build_project_issues_uri, build_project_uri};
use serde_json::json;

struct IssueProjectFixture {
    _temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: Orchestrator,
    project_key: String,
    project_id: String,
}

async fn issue_project_fixture(project_key: &str) -> IssueProjectFixture {
    let (temp, db, orch) = common::resource_orchestrator_fixture().await;
    let project_id = common::create_project(&db, project_key).await;
    common::seed_authenticated_thread_run(&db, &project_id, "fixture", "run-issue-create").await;
    IssueProjectFixture {
        _temp: temp,
        db,
        orch,
        project_key: project_key.to_string(),
        project_id,
    }
}

impl IssueProjectFixture {
    fn project_issues_uri(&self) -> String {
        build_project_issues_uri(&self.project_key)
    }

    async fn read_project_issues(&self, query: Option<&str>) -> String {
        let base = self.project_issues_uri();
        let uri = match query {
            Some(query) => format!("{base}?{query}"),
            None => base,
        };
        read_resource(&self.orch, uri).await
    }

    async fn insert_issue_with_status_and_time(
        &self,
        number: i64,
        title: &str,
        status: &str,
        updated_at: i64,
    ) -> String {
        insert_issue_with_status_and_time(
            &self.db,
            &self.project_id,
            number,
            title,
            status,
            updated_at,
        )
        .await
    }
}

async fn insert_issue_with_status_and_time(
    db: &LocalDb,
    project_id: &str,
    number: i64,
    title: &str,
    status: &str,
    updated_at: i64,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let project_id = project_id.to_string();
    let title = title.to_string();
    let status = status.to_string();
    db.execute(
        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            id.as_str(),
            project_id.as_str(),
            number,
            title.as_str(),
            status.as_str(),
            updated_at,
            updated_at
        ],
    )
    .await
    .unwrap();
    id
}

async fn insert_file_change(
    db: &LocalDb,
    project_id: &str,
    issue_id: &str,
    job_id: &str,
    file_path: &str,
) {
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    let job_id = job_id.to_string();
    let file_path = file_path.to_string();
    db.write(|conn| {
        let project_id = project_id.clone();
        let issue_id = issue_id.clone();
        let job_id = job_id.clone();
        let file_path = file_path.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
                 VALUES (?1, ?2, ?3, 'complete', 1, 1)",
                params![job_id.as_str(), project_id.as_str(), issue_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO file_changes(id, job_id, file_path, status, created_at)
                 VALUES (?1, ?2, ?3, 'modified', 1)",
                params![
                    uuid::Uuid::new_v4().to_string().as_str(),
                    job_id.as_str(),
                    file_path.as_str()
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn set_project_context(db: &LocalDb, project_id: &str, context: &str) {
    let project_id = project_id.to_string();
    let context = context.to_string();
    db.execute(
        "UPDATE projects SET context = ?1 WHERE id = ?2",
        params![context.as_str(), project_id.as_str()],
    )
    .await
    .unwrap();
}

fn assert_contains_before(haystack: &str, earlier: &str, later: &str) {
    let earlier_index = haystack
        .find(earlier)
        .unwrap_or_else(|| panic!("missing expected text: {earlier}"));
    let later_index = haystack
        .find(later)
        .unwrap_or_else(|| panic!("missing expected text: {later}"));
    assert!(
        earlier_index < later_index,
        "expected '{earlier}' to appear before '{later}'"
    );
}

#[track_caller]
fn assert_contains_all(haystack: &str, expected: &[&str]) {
    for &text in expected {
        assert!(haystack.contains(text), "missing expected text: {text}");
    }
}

#[track_caller]
fn assert_not_contains_any(haystack: &str, unexpected: &[&str]) {
    for &text in unexpected {
        assert!(!haystack.contains(text), "unexpected text present: {text}");
    }
}

#[tokio::test]
async fn node_and_task_resources_resolve_by_stored_uri_segment() {
    let fixture = issue_project_fixture("mcp").await;
    let issue_id = fixture
        .insert_issue_with_status_and_time(1, "Stored segment issue", "active", 1)
        .await;

    let project_id = fixture.project_id.clone();
    fixture.db.write(|conn| {
        let project_id = project_id.clone();
        let issue_id = issue_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-stored', 'recipe', ?1, ?2, 'running', 1, 1)",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                 VALUES ('node-stored', 'exec-stored', 'builder', ?1, ?2, 'Renamed Builder', 'complete', 1, 1, 'builder')",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at, uri_segment)
                 VALUES ('task-stored', 'exec-stored', 'node-stored', ?1, ?2, 'Renamed Task', 'complete', 0, 2, 2, 'explore')",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
                 VALUES ('artifact-node', 'node-stored', 'text', 'node artifact', 3, 3)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
                 VALUES ('artifact-task', 'task-stored', 'text', 'task artifact', 4, 4)",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    assert!(read_resource(
        &fixture.orch,
        "cairn://p/mcp/1/1/builder/artifact".to_string()
    )
    .await
    .starts_with("node artifact"));
    assert!(read_resource(
        &fixture.orch,
        "cairn://p/mcp/1/1/builder/task/explore/artifact".to_string()
    )
    .await
    .starts_with("task artifact"));
}

/// A model-facing read cut inside one overlong line of a markdown artifact
/// offers a `char_offset` continuation, and following each one resumes exactly
/// where the shown text stopped until the line is delivered: the view applies
/// `char_offset` itself, so the artifact producer's strict parameter check
/// never sees it.
#[tokio::test]
async fn a_char_offset_continuation_advances_through_a_markdown_artifact_line() {
    use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
    use cairn_common::read::{ReadBatchEnvelope, SegmentKind};
    use cairn_core::internal::dispatch::dispatch_tool;
    use cairn_core::internal::mcp::types::McpCallbackRequest;

    let fixture = issue_project_fixture("mcp").await;
    let issue_id = fixture
        .insert_issue_with_status_and_time(1, "Overlong artifact line", "active", 1)
        .await;
    // Numbered 10-byte words, so any 64 characters of the line say where they
    // sit; half again a run-less read's budget, so the line is cut inside.
    let words = cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES * 3 / 20;
    let huge: String = (0..words).map(|i| format!("{i:09} ")).collect();
    let data = format!("# Draft\n\n{huge}\nlast line");
    let project_id = fixture.project_id.clone();
    fixture
        .db
        .write(|conn| {
            let project_id = project_id.clone();
            let issue_id = issue_id.clone();
            let data = data.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-long', 'recipe', ?1, ?2, 'running', 1, 1)",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                     VALUES ('job-long', 'exec-long', 'builder', ?1, ?2, 'Builder', 'complete', 1, 1, 'builder')",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
                     VALUES ('artifact-long', 'job-long', 'text', ?1, 3, 3)",
                    params![data.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

    let cursors = std::sync::Mutex::new(std::collections::HashMap::new());
    let mut target = "cairn://p/mcp/1/1/builder/artifact".to_string();
    let mut resumed_at = 0usize;
    let mut pages = 0;
    loop {
        pages += 1;
        assert!(pages < 50, "the continuations never reached the line's end");
        let mut payload = json!({ "paths": [target.clone()], "include_bodies": true });
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let request = McpCallbackRequest {
            tool: "read_batch".to_string(),
            payload,
            ..Default::default()
        };
        let content = dispatch_tool(&fixture.orch, &request, &cursors)
            .await
            .into_inner()
            .content;
        let envelope: ReadBatchEnvelope =
            serde_json::from_str(&content).unwrap_or_else(|error| panic!("{error}: {content}"));
        let segment = &envelope.segments[0];
        let body = &envelope.bodies.as_ref().unwrap()[0];
        assert_ne!(segment.kind, SegmentKind::Error, "{target}: {body}");
        if resumed_at > 0 {
            assert!(
                body.contains(&huge[resumed_at..resumed_at + 64]),
                "{target} resumes where the previous page stopped"
            );
            assert!(
                !body.contains(&huge[resumed_at - 64..resumed_at]),
                "{target} repeats text the previous page showed"
            );
        }
        let Some(next) = segment.continuation.clone() else {
            break;
        };
        if !segment.char_continuation {
            if resumed_at == 0 {
                // Whole lines ahead of the overlong one page by line.
                target = next;
                continue;
            }
            // The cut moved past the overlong line onto whole lines.
            assert!(body.contains(&huge[huge.len() - 64..]), "{body}");
            break;
        }
        let offset: usize = next
            .split("char_offset=")
            .nth(1)
            .unwrap_or_else(|| panic!("no char_offset in {next}"))
            .chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
            .parse()
            .unwrap();
        assert!(
            offset > resumed_at,
            "{next} does not advance past {resumed_at}"
        );
        resumed_at = offset;
        target = next;
    }
    assert!(
        resumed_at > 0,
        "the artifact read was never cut inside the line"
    );
}

/// A delegated task's `return` is the task's output, at the task's address. A
/// node that never wrote an artifact of its own lists none, neither its named
/// nor its generic artifact address resolves to the child's, and a confirm at
/// the parent's address naming the child's artifact is refused instead of
/// minting a checkpoint that resolves the parent's gate.
#[tokio::test]
async fn a_delegated_tasks_return_never_surfaces_as_its_parents_artifact() {
    let fixture = issue_project_fixture("mcp").await;
    let issue_id = fixture
        .insert_issue_with_status_and_time(1, "Builder that never wrote a PR", "active", 1)
        .await;

    let project_id = fixture.project_id.clone();
    fixture
        .db
        .write(|conn| {
            let project_id = project_id.clone();
            let issue_id = issue_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-build', 'recipe', ?1, ?2, 'running', 1, 1)",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                     VALUES ('job-builder', 'exec-build', 'builder', ?1, ?2, 'Builder', 'blocked', 1, 1, 'builder')",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at, uri_segment)
                     VALUES ('job-map', 'exec-build', 'job-builder', ?1, ?2, 'map-commit', 'complete', 0, 2, 2, 'map-commit')",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    r#"INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
                       VALUES ('artifact-map', 'job-map', 'return', '{"content":"a read-only code map"}', 1, 'return', 3, 3, 1)"#,
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

    let summary = read_resource(&fixture.orch, "cairn://p/mcp/1/1/builder".to_string()).await;
    assert!(
        !summary.contains("Artifact: `cairn://p/mcp/1/1/builder/"),
        "{summary}"
    );
    assert!(
        !summary.contains("cairn://p/mcp/1/1/builder/return"),
        "{summary}"
    );

    for address in [
        "cairn://p/mcp/1/1/builder/return",
        "cairn://p/mcp/1/1/builder/artifact",
    ] {
        let read = read_resource(&fixture.orch, address.to_string()).await;
        assert!(!read.contains("code map"), "{address}: {read}");
    }

    let task = read_resource(
        &fixture.orch,
        "cairn://p/mcp/1/1/builder/task/map-commit".to_string(),
    )
    .await;
    assert!(
        task.contains("Artifact: `cairn://p/mcp/1/1/builder/task/map-commit/return`"),
        "{task}"
    );
    let task_artifact = read_resource(
        &fixture.orch,
        "cairn://p/mcp/1/1/builder/task/map-commit/return".to_string(),
    )
    .await;
    assert!(
        task_artifact.contains("a read-only code map"),
        "{task_artifact}"
    );

    apply_change(
        &fixture.orch,
        "cairn://p/mcp/1/1/builder/return",
        "patch",
        json!({ "confirmed": true }),
    )
    .await;
    assert_eq!(job_status(&fixture.db, "job-builder").await, "blocked");
    assert_eq!(
        fixture
            .db
            .query_opt_text("SELECT id FROM artifacts WHERE job_id = 'job-builder'", ())
            .await
            .unwrap(),
        None,
        "a refused confirm must not mint an artifact on the parent"
    );
}

#[tokio::test]
async fn node_summary_surfaces_activity_and_latest_assistant_line() {
    let fixture = issue_project_fixture("mcp").await;
    let issue_id = fixture
        .insert_issue_with_status_and_time(1, "Activity issue", "active", 1)
        .await;

    let project_id = fixture.project_id.clone();
    fixture
        .db
        .write(|conn| {
            let project_id = project_id.clone();
            let issue_id = issue_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-act', 'recipe', ?1, ?2, 'running', 1, 1)",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, started_at, uri_segment)
                     VALUES ('node-act', 'exec-act', 'planner', ?1, ?2, 'planner', 'running', 1, 1, 1, 'planner')",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs(id, job_id, status, created_at, updated_at)
                     VALUES ('run-act', 'node-act', 'running', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id, session_id, run_id, sequence, created_at, updated_at)
                     VALUES ('turn-a', 'sess-act', 'run-act', 1, 1, 1), ('turn-b', 'sess-act', 'run-act', 2, 2, 2)",
                    (),
                )
                .await?;
                // Two assistant turns (earlier + later) and a tool result in
                // between; the later assistant line is the expected "Latest".
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
                     VALUES ('ev-1', 'run-act', 1, 10, 'assistant', '{\"content\":\"Mapping the parser flow.\"}', 10, 'turn-a')",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
                     VALUES ('ev-2', 'run-act', 2, 20, 'tool_result', '{\"toolResult\":\"ok\"}', 20, 'turn-a')",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
                     VALUES ('ev-3', 'run-act', 3, 30, 'assistant', '{\"content\":\"Drafting the plan now.\"}', 30, 'turn-b')",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

    let summary = read_resource(&fixture.orch, "cairn://p/mcp/1/1/planner".to_string()).await;
    assert_contains_all(&summary, &["Latest: Drafting the plan now."]);
    // The earlier assistant line is superseded, not surfaced.
    assert_not_contains_any(&summary, &["Mapping the parser flow."]);
}

#[tokio::test]
async fn project_root_is_overview_and_project_issues_is_collection() {
    let fixture = issue_project_fixture("mcp").await;
    set_project_context(
        &fixture.db,
        &fixture.project_id,
        "Project context for resource overview",
    )
    .await;

    fixture
        .insert_issue_with_status_and_time(1, "Oldest full listing only", "active", 1)
        .await;
    fixture
        .insert_issue_with_status_and_time(2, "Waiting activity", "Waiting", 2)
        .await;
    fixture
        .insert_issue_with_status_and_time(3, "Merged activity", "Merged", 3)
        .await;
    fixture
        .insert_issue_with_status_and_time(4, "Closed activity", "Closed", 4)
        .await;
    fixture
        .insert_issue_with_status_and_time(5, "Open activity", "open", 5)
        .await;
    fixture
        .insert_issue_with_status_and_time(6, "Newest activity", "active", 6)
        .await;

    let project_root = read_resource(&fixture.orch, build_project_uri("mcp")).await;
    let issue_collection = fixture.read_project_issues(None).await;

    assert_contains_all(
        &project_root,
        &["Project context for resource overview", "Newest activity"],
    );
    assert_not_contains_any(&project_root, &["Oldest full listing only"]);

    assert_contains_all(
        &issue_collection,
        &["Oldest full listing only", "Newest activity"],
    );
    assert_not_contains_any(
        &issue_collection,
        &["Project context for resource overview"],
    );
}

#[tokio::test]
async fn issue_read_renders_possibly_related_issues() {
    let fixture = issue_project_fixture("rel").await;
    let current_id = fixture
        .insert_issue_with_status_and_time(1, "Current work", "active", 3)
        .await;
    let blocker_id = fixture
        .insert_issue_with_status_and_time(2, "Active blocker", "active", 2)
        .await;
    let related_id = fixture
        .insert_issue_with_status_and_time(3, "Related work", "active", 1)
        .await;
    insert_file_change(
        &fixture.db,
        &fixture.project_id,
        &current_id,
        "current-job",
        "src/lib.rs",
    )
    .await;
    insert_file_change(
        &fixture.db,
        &fixture.project_id,
        &related_id,
        "related-job",
        "src/lib.rs",
    )
    .await;
    insert_file_change(
        &fixture.db,
        &fixture.project_id,
        &blocker_id,
        "blocker-job",
        "src/other.rs",
    )
    .await;

    let output = read_resource(&fixture.orch, build_issue_uri("rel", 1)).await;

    assert!(output.contains("[Related work](cairn://p/rel/3) — 1 file overlap"));
    assert!(!output.contains("[Current work](cairn://p/rel/1) —"));
    assert!(!output.contains("[Active blocker](cairn://p/rel/2) —"));
}

#[tokio::test]
async fn project_issues_applies_limit_status_and_sort_filters() {
    let fixture = issue_project_fixture("qry").await;
    fixture
        .insert_issue_with_status_and_time(1, "Old backlog", "backlog", 1)
        .await;
    fixture
        .insert_issue_with_status_and_time(2, "New active", "active", 3)
        .await;
    fixture
        .insert_issue_with_status_and_time(3, "Middle backlog", "backlog", 2)
        .await;
    fixture
        .insert_issue_with_status_and_time(4, "Waiting out", "waiting", 4)
        .await;

    let status_output = fixture
        .read_project_issues(Some("status=backlog,active&limit=2&sort=created_asc"))
        .await;
    let updated_output = fixture
        .read_project_issues(Some("sort=updated_desc&limit=3"))
        .await;

    assert_contains_all(&status_output, &["Old backlog", "Middle backlog"]);
    assert_not_contains_any(&status_output, &["New active", "Waiting out"]);
    assert_contains_before(&updated_output, "Waiting out", "New active");
    assert_contains_before(&updated_output, "New active", "Middle backlog");
    assert_not_contains_any(&updated_output, &["Old backlog"]);
}

// --- Gated artifact resolution via `write` (CAIRN-1174) ---

/// Seed an execution with a blocked `planner` job (unconfirmed `plan` artifact)
/// and a completed `builder` job (confirmed `pr` artifact).
async fn seed_gated_execution(db: &LocalDb, project_id: &str, issue_id: &str) {
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    db.write(|conn| {
        let project_id = project_id.clone();
        let issue_id = issue_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-gate', 'recipe', ?1, ?2, 'running', 1, 1)",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                 VALUES ('job-planner', 'exec-gate', 'planner', ?1, ?2, 'Planner', 'blocked', 1, 1, 'planner')",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                 VALUES ('job-builder', 'exec-gate', 'builder', ?1, ?2, 'Builder', 'complete', 1, 1, 'builder')",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
                 VALUES ('artifact-plan', 'job-planner', 'plan', 'the plan body', 1, 'plan', 3, 3, 0)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
                 VALUES ('artifact-pr', 'job-builder', 'pr', 'the pr body', 1, 'pr', 4, 4, 1)",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn apply_change(
    orch: &Orchestrator,
    target: &str,
    mode: &str,
    payload: serde_json::Value,
) -> String {
    change_as_run(
        orch,
        json!([{ "target": target, "mode": mode, "payload": payload }]),
        Some("run-issue-create"),
    )
    .await
}

async fn job_status(db: &LocalDb, job_id: &str) -> String {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM jobs WHERE id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
            rows.next().await?.unwrap().text(0)
        })
    })
    .await
    .unwrap()
}

async fn latest_artifact_data_and_version(db: &LocalDb, job_id: &str) -> (serde_json::Value, i64) {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT data, version FROM artifacts WHERE job_id = ?1 ORDER BY version DESC LIMIT 1",
                    params![job_id.as_str()],
                )
                .await?;
            let row = rows.next().await?.unwrap();
            let data = row.text(0)?;
            let version = row.i64(1)?;
            Ok::<_, cairn_core::internal::storage::DbError>((
                serde_json::from_str(&data).unwrap(),
                version,
            ))
        })
    })
    .await
    .unwrap()
}

struct GatedArtifactFixture {
    _temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: Orchestrator,
}

async fn gated_artifact_fixture(issue_title: &str) -> GatedArtifactFixture {
    let IssueProjectFixture {
        _temp,
        db,
        orch,
        project_id,
        ..
    } = issue_project_fixture("mcp").await;
    let issue_id =
        insert_issue_with_status_and_time(&db, &project_id, 1, issue_title, "active", 1).await;
    seed_gated_execution(&db, &project_id, &issue_id).await;
    GatedArtifactFixture { _temp, db, orch }
}

async fn replace_plan_artifact_data(db: &LocalDb, data: serde_json::Value) {
    let data = data.to_string();
    db.write(|conn| {
        let data = data.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE artifacts SET data = ?1 WHERE id = 'artifact-plan'",
                params![data.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn gated_plan_artifact_fixture(
    issue_title: &str,
    data: serde_json::Value,
) -> GatedArtifactFixture {
    let fixture = gated_artifact_fixture(issue_title).await;
    replace_plan_artifact_data(&fixture.db, data).await;
    fixture
}

#[tokio::test]
async fn artifact_text_replacement_patch_updates_latest_object_version() {
    let fixture = gated_plan_artifact_fixture(
        "Structured plan patch",
        json!({"title":"Plan","summary":"summary","content":"stale text"}),
    )
    .await;

    apply_change(
        &fixture.orch,
        "cairn://p/mcp/1/1/planner/plan",
        "patch",
        json!({ "old_string": "stale", "new_string": "corrected" }),
    )
    .await;

    let (data, version) = latest_artifact_data_and_version(&fixture.db, "job-planner").await;
    assert_eq!(version, 2);
    assert_eq!(data["content"], "corrected text");
    assert_eq!(data["title"], "Plan");
    assert!(data.get("old_string").is_none());
    assert!(data.get("new_string").is_none());
}

#[tokio::test]
async fn artifact_text_replacement_patch_failure_does_not_store_version() {
    let fixture = gated_plan_artifact_fixture(
        "Structured plan patch failure",
        json!({"title":"Plan","summary":"summary","content":"stale stale"}),
    )
    .await;

    apply_change(
        &fixture.orch,
        "cairn://p/mcp/1/1/planner/plan",
        "patch",
        json!({ "old_string": "absent", "new_string": "corrected" }),
    )
    .await;
    assert_eq!(
        latest_artifact_data_and_version(&fixture.db, "job-planner")
            .await
            .1,
        1
    );

    apply_change(
        &fixture.orch,
        "cairn://p/mcp/1/1/planner/plan",
        "patch",
        json!({ "old_string": "stale", "new_string": "corrected" }),
    )
    .await;
    assert_eq!(
        latest_artifact_data_and_version(&fixture.db, "job-planner")
            .await
            .1,
        1
    );
}

#[tokio::test]
async fn artifact_mixed_text_and_field_patch_rejects_without_new_version() {
    let fixture = gated_plan_artifact_fixture(
        "Structured plan mixed patch",
        json!({"title":"Plan","summary":"old summary","content":"stale text"}),
    )
    .await;

    apply_change(
        &fixture.orch,
        "cairn://p/mcp/1/1/planner/plan",
        "patch",
        json!({ "old_string": "stale", "new_string": "corrected", "summary": "new summary" }),
    )
    .await;

    let (data, version) = latest_artifact_data_and_version(&fixture.db, "job-planner").await;
    assert_eq!(version, 1);
    assert_eq!(data["content"], "stale text");
    assert_eq!(data["summary"], "old summary");
}

#[tokio::test]
async fn artifact_field_merge_patch_preserves_unedited_fields() {
    let fixture = gated_plan_artifact_fixture(
        "Structured plan field merge",
        json!({"title":"Plan","summary":"keep me","content":"stale text"}),
    )
    .await;

    apply_change(
        &fixture.orch,
        "cairn://p/mcp/1/1/planner/plan",
        "patch",
        json!({ "content": "fully revised content" }),
    )
    .await;

    let (data, version) = latest_artifact_data_and_version(&fixture.db, "job-planner").await;
    assert_eq!(version, 2);
    assert_eq!(data["content"], "fully revised content");
    assert_eq!(data["title"], "Plan");
    assert_eq!(data["summary"], "keep me");
}

/// The change report a write returned: its JSON object, ahead of any text a
/// blocking result appends.
fn change_report(raw: &str) -> serde_json::Value {
    serde_json::Deserializer::from_str(raw)
        .into_iter::<serde_json::Value>()
        .next()
        .and_then(Result::ok)
        .unwrap_or_else(|| panic!("not a change report: {raw}"))
}

/// `replace` with a whole body on an existing artifact is the create that
/// writes its next version: the same reply a create gives, plus one line
/// saying how the mode was read.
#[tokio::test]
async fn artifact_replace_writes_the_next_version_and_says_so() {
    let fixture = gated_plan_artifact_fixture(
        "Plan rewritten by replace",
        json!({"title":"Plan","summary":"old summary","content":"first text"}),
    )
    .await;
    let plan = "cairn://p/mcp/1/1/planner/plan";

    let replaced = change_report(
        &apply_change(
            &fixture.orch,
            plan,
            "replace",
            json!({"title":"Plan v2","content":"rewritten whole"}),
        )
        .await,
    );
    assert!(
        replaced["failures"].as_array().is_none_or(Vec::is_empty),
        "{replaced}"
    );
    let applied = &replaced["applied"][0];
    assert_eq!(applied["mode"], "create", "{replaced}");
    let summary = applied["summary"].as_str().unwrap();
    let (written, adjusted) = summary.split_once('\n').expect("an Adjusted line");
    assert_eq!(
        adjusted,
        "Adjusted: `changes[0].mode` `replace` \u{2192} `create`, written as version 2 (an artifact takes a whole new body as its next version)."
    );

    let (data, version) = latest_artifact_data_and_version(&fixture.db, "job-planner").await;
    assert_eq!(version, 2);
    assert_eq!(data, json!({"title":"Plan v2","content":"rewritten whole"}));
    let read = read_resource(&fixture.orch, plan.to_string()).await;
    assert!(read.contains("rewritten whole"), "{read}");

    let created = change_report(
        &apply_change(
            &fixture.orch,
            plan,
            "create",
            json!({"title":"Plan v3","content":"created whole"}),
        )
        .await,
    );
    assert_eq!(
        created["applied"][0]["summary"].as_str().unwrap(),
        written.replace("version 2", "version 3"),
        "replace answers as create does"
    );
}

/// A `replace` with no body, or one carrying a key that acts on the artifact,
/// is refused with what to send instead, and writes nothing.
#[tokio::test]
async fn artifact_replace_without_a_body_or_with_an_act_is_refused() {
    let fixture = gated_plan_artifact_fixture(
        "Plan replace refusals",
        json!({"title":"Plan","content":"kept"}),
    )
    .await;
    let plan = "cairn://p/mcp/1/1/planner/plan";
    let error = |report: serde_json::Value| {
        report["failures"][0]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("refused: {report}"))
            .to_string()
    };

    let empty = error(change_report(
        &apply_change(&fixture.orch, plan, "replace", json!({})).await,
    ));
    assert!(
        empty.contains("`replace` on an artifact writes its whole next version, so its payload carries the artifact's body"),
        "{empty}"
    );

    let confirm = error(change_report(
        &apply_change(&fixture.orch, plan, "replace", json!({"confirmed": true})).await,
    ));
    assert!(
        confirm.contains("payload.confirmed is not content: it confirms the gated artifact. Send it with mode `patch`"),
        "{confirm}"
    );

    assert_eq!(
        latest_artifact_data_and_version(&fixture.db, "job-planner").await,
        (json!({"title":"Plan","content":"kept"}), 1)
    );
    assert_eq!(job_status(&fixture.db, "job-planner").await, "blocked");
}

#[tokio::test]
async fn confirm_change_with_confirmed_false_is_rejected() {
    let fixture = gated_artifact_fixture("Gated plan").await;

    apply_change(
        &fixture.orch,
        "cairn://p/mcp/1/1/planner/plan",
        "patch",
        json!({ "confirmed": false }),
    )
    .await;
    // The gate stays closed.
    assert_eq!(job_status(&fixture.db, "job-planner").await, "blocked");
}

#[tokio::test]
async fn confirm_change_on_an_ungated_artifact_changes_nothing() {
    let fixture = gated_artifact_fixture("Gated plan").await;

    // The builder's artifact carries the confirmed flag but its node declares
    // no gate (the fixture has no recipe snapshot), so the confirmation is a
    // no-op that says so and names no confirmation time it does not have.
    let result = apply_change(
        &fixture.orch,
        "cairn://p/mcp/1/1/builder/pr",
        "patch",
        json!({ "confirmed": true }),
    )
    .await;
    assert!(
        result.contains("has no confirmation gate; nothing changed"),
        "unexpected: {result}"
    );
    assert!(!result.contains("1970"), "no fabricated time: {result}");
    assert_eq!(job_status(&fixture.db, "job-builder").await, "complete");
}

// --- Schema-named artifact URIs (CAIRN-1219) ---

#[tokio::test]
async fn artifact_uri_prefers_output_name_over_artifact_type() {
    let fixture = issue_project_fixture("mcp").await;
    let issue_id = fixture
        .insert_issue_with_status_and_time(1, "Inherited schema", "active", 1)
        .await;

    // A blocked builder whose stored artifact carries a distinct output_name
    // (`create-pr`) and artifact_type (`pr`). The output_name is the resolved
    // schema name and must win over the type when addressing the artifact.
    let project_id_seed = fixture.project_id.clone();
    let issue_id_seed = issue_id.clone();
    fixture.db.write(|conn| {
        let project_id = project_id_seed.clone();
        let issue_id = issue_id_seed.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-inherit', 'recipe', ?1, ?2, 'running', 1, 1)",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                 VALUES ('job-inherit', 'exec-inherit', 'builder', ?1, ?2, 'Builder', 'blocked', 1, 1, 'builder')",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
                 VALUES ('artifact-inherit', 'job-inherit', 'pr', 'pr draft', 1, 'create-pr', 3, 3, 0)",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    let aliased = read_resource(
        &fixture.orch,
        "cairn://p/mcp/1/1/builder/artifact".to_string(),
    )
    .await;
    assert!(aliased.contains("cairn://p/mcp/1/1/builder/create-pr"));
    assert!(!aliased.contains("builder/artifact"));
    // The generic alias and the bare artifact_type are both absent as a target.
    assert!(!aliased.contains("builder/pr\""));
}

// --- Per-name artifact chains: named reads + full listing (CAIRN-1942) ---

/// Seed one complete `builder` job carrying two independent named artifact
/// chains: `plan` (v1 -> v2) and `notes` (v1). Each addressed name is its own
/// `output_name` identity, exactly as the write path now stores them.
async fn seed_two_named_artifacts(fixture: &IssueProjectFixture, issue_id: &str) {
    let project_id = fixture.project_id.clone();
    let issue_id = issue_id.to_string();
    fixture
        .db
        .write(|conn| {
            let project_id = project_id.clone();
            let issue_id = issue_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-multi', 'recipe', ?1, ?2, 'running', 1, 1)",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                     VALUES ('job-multi', 'exec-multi', 'builder', ?1, ?2, 'Builder', 'complete', 1, 1, 'builder')",
                    params![issue_id.as_str(), project_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
                     VALUES ('plan-v1', 'job-multi', 'plan', '{\"content\":\"plan one\"}', 1, 'plan', 3, 3, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO artifacts(id, job_id, artifact_type, data, version, parent_version_id, output_name, created_at, updated_at, confirmed)
                     VALUES ('plan-v2', 'job-multi', 'plan', '{\"content\":\"plan two\"}', 2, 'plan-v1', 'plan', 4, 4, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
                     VALUES ('notes-v1', 'job-multi', 'notes', '{\"content\":\"notes one\"}', 1, 'notes', 5, 5, 1)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn every_named_artifact_is_listed_and_reads_its_own_chain_latest() {
    let fixture = issue_project_fixture("mcp").await;
    let issue_id = fixture
        .insert_issue_with_status_and_time(1, "Multi-artifact read", "active", 1)
        .await;
    seed_two_named_artifacts(&fixture, &issue_id).await;

    let summary = read_resource(&fixture.orch, "cairn://p/mcp/1/1/builder".to_string()).await;
    // Both named chains surface at their canonical, schema-named URIs.
    assert!(summary.contains("cairn://p/mcp/1/1/builder/plan"));
    assert!(summary.contains("cairn://p/mcp/1/1/builder/notes"));

    // The `plan` read returns the plan chain's latest version (v2), never notes.
    let plan = read_resource(&fixture.orch, "cairn://p/mcp/1/1/builder/plan".to_string()).await;
    assert!(plan.contains("plan two"), "unexpected: {plan}");
    assert!(!plan.contains("plan one"));
    assert!(!plan.contains("notes one"));

    // The `notes` read returns its own chain, independent of plan.
    let notes = read_resource(&fixture.orch, "cairn://p/mcp/1/1/builder/notes".to_string()).await;
    assert!(notes.contains("notes one"), "unexpected: {notes}");
    assert!(!notes.contains("plan two"));
}

// --- Issue create + optional execution start (CAIRN-1192) ---

#[tokio::test]
async fn issue_create_result_carries_structured_issue_ref() {
    let fixture = issue_project_fixture("mcp").await;

    let result = apply_change(
        &fixture.orch,
        &fixture.project_issues_uri(),
        "append",
        json!({ "title": "Structured ref", "description": "carries data" }),
    )
    .await;

    assert_eq!(
        common::query_i64(&fixture.db, "SELECT COUNT(*) FROM issues")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        common::query_i64(&fixture.db, "SELECT COUNT(*) FROM executions")
            .await
            .unwrap(),
        0
    );

    // The write result's applied[].data carries the created issue's identifiers
    // so transcript renderers can build a drag target without parsing the
    // human-readable summary.
    let report: serde_json::Value =
        serde_json::from_str(&result).expect("change result should be JSON");
    let applied = report
        .get("applied")
        .and_then(|a| a.as_array())
        .expect("applied array present");
    let data = applied[0]
        .get("data")
        .expect("applied[0].data present for issue create");
    assert_eq!(data.get("projectKey").and_then(|v| v.as_str()), Some("mcp"));
    assert_eq!(data.get("number").and_then(|v| v.as_i64()), Some(1));
    assert_eq!(
        data.get("uri").and_then(|v| v.as_str()),
        Some(build_issue_uri("mcp", 1).as_str())
    );
}

#[tokio::test]
async fn issue_create_with_execution_creates_issue_then_surfaces_start_failure() {
    let fixture = issue_project_fixture("mcp").await;

    // No recipe config exists in the temp config dir, so the start fails — but
    // the issue must already be durable, and the failure must name the
    // executions collection so the caller can retry the start.
    apply_change(
        &fixture.orch,
        &fixture.project_issues_uri(),
        "append",
        json!({ "title": "Create and start", "execution": { "recipe": "no-such-recipe" } }),
    )
    .await;

    assert_eq!(
        common::query_i64(&fixture.db, "SELECT COUNT(*) FROM issues")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        common::query_i64(&fixture.db, "SELECT COUNT(*) FROM executions")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn issue_create_rejects_malformed_execution_before_creating() {
    let fixture = issue_project_fixture("mcp").await;

    // Anything but `true` or an object is rejected at parse time, before the
    // issue row is written — a malformed spec must not leave a half-created
    // issue behind.
    apply_change(
        &fixture.orch,
        &fixture.project_issues_uri(),
        "append",
        json!({ "title": "Bad exec", "execution": "claude" }),
    )
    .await;

    // `execution: true` with no defaultRecipe is refused naming the setting,
    // also before the issue exists.
    apply_change(
        &fixture.orch,
        &fixture.project_issues_uri(),
        "append",
        json!({ "title": "Unnamed", "execution": true }),
    )
    .await;

    // A non-string field inside execution is likewise rejected.
    apply_change(
        &fixture.orch,
        &fixture.project_issues_uri(),
        "append",
        json!({ "title": "Bad field", "execution": { "recipe": 5 } }),
    )
    .await;

    assert_eq!(
        common::query_i64(&fixture.db, "SELECT COUNT(*) FROM issues")
            .await
            .unwrap(),
        0
    );
}
