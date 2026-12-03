#[cfg(unix)]
use std::path::Path;
use std::sync::Arc;

use serde_json::{json, Value};

use super::data::{compose, page_badge, validate, MAX_PAGE_BYTES};
use super::log::{list, record_retaining, truncate_detail, PageCall, DETAIL_MAX_BYTES};
use super::read::{envelope_or_error, gate_targets};
use super::*;
use crate::db::DbState;
use crate::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use crate::models::CreateThread;
use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
use crate::services::testing::{CapturingEmitter, TestServicesBuilder};
use crate::storage::{LocalDb, RowExt, SearchIndex};

async fn seeded() -> (Orchestrator, Arc<CapturingEmitter>) {
    let local = LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("p.db"))
        .await
        .unwrap();
    local
        .execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i','p',7,'Draft work','active',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e','build','i','p','running',1,1);
             INSERT INTO jobs (id, project_id, issue_id, execution_id, node_name, uri_segment, agent_config_id, status, created_at, updated_at)
               VALUES ('node-job','p','i','e','Builder','builder','build','running',1,1);",
        )
        .await
        .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    let emitter = Arc::new(CapturingEmitter::new());
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        tempfile::tempdir().unwrap().keep(),
    )
    .build();
    for name in ["roadmap", "devops"] {
        crate::threads::crud::create(
            &orch.db.local,
            CreateThread {
                project_id: "p".into(),
                name: Some(name.into()),
                jurisdiction: None,
                definition: None,
                migrated_from_number: None,
                model: None,
            },
        )
        .await
        .unwrap();
        // Each thread's own run, on its session: pages are written only by
        // their owner, and only through an authenticated run.
        let session = match session_jobs(&orch, name).await.first() {
            Some(session) => session.clone(),
            None => {
                orch.db
                    .local
                    .execute(
                        "INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id,
                                           status, created_at, updated_at, uri_segment)
                         SELECT ?1, id, 'p', 'thread', 'thread', 'running', 1, 1, 'thread'
                         FROM threads WHERE name = ?2",
                        cairn_db::turso::params![format!("{name}-session"), name],
                    )
                    .await
                    .unwrap();
                format!("{name}-session")
            }
        };
        seed_run(&orch, &format!("{name}-run"), &session).await;
    }
    seed_run(&orch, "node-run", "node-job").await;
    (orch, emitter)
}

/// The run that owns `target`'s page: the thread's own, or the issue node's.
fn owner_run(target: &str) -> &'static str {
    if target.starts_with("cairn://p/prj/roadmap/") {
        "roadmap-run"
    } else if target.starts_with("cairn://p/prj/devops/") {
        "devops-run"
    } else {
        "node-run"
    }
}

fn request() -> McpCallbackRequest {
    McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "change".to_string(),
        payload: json!({}),
        tool_use_id: None,
        origin: None,
    }
}

/// Write `target` as its owner would.
async fn write(
    orch: &Orchestrator,
    target: &str,
    mode: ChangeMode,
    payload: Value,
) -> Result<String, String> {
    let item = ChangeItem {
        target: target.to_string(),
        mode,
        payload: Some(payload),
    };
    let request = McpCallbackRequest {
        run_id: Some(owner_run(target).to_string()),
        ..request()
    };
    crate::resources::mutations::dispatch_resource_change(orch, &request, 0, &item, false)
        .await
        .map(|change| change.summary)
        .map_err(|failure| failure.error)
}

async fn write_as(
    orch: &Orchestrator,
    run_id: &str,
    target: &str,
    payload: Value,
) -> Result<String, String> {
    let item = ChangeItem {
        target: target.to_string(),
        mode: ChangeMode::Create,
        payload: Some(payload),
    };
    let request = McpCallbackRequest {
        run_id: Some(run_id.to_string()),
        ..request()
    };
    crate::resources::mutations::dispatch_resource_change(orch, &request, 0, &item, false)
        .await
        .map(|change| change.summary)
        .map_err(|failure| failure.error)
}

/// The words agents reach for when writing a thread's starter tables are
/// carried out through the whole write handler on the first call: the rows
/// are stored, and the reply names every adjustment.
#[tokio::test]
async fn a_thread_writes_its_record_in_the_words_agents_reach_for() {
    let (orch, _) = seeded().await;
    let request = McpCallbackRequest {
        run_id: Some("roadmap-run".to_string()),
        tool: "write".to_string(),
        payload: json!({"changes": [
            {"target": "cairn://p/prj/roadmap/db/journal", "mode": "append",
             "payload": {"kind": "decision", "body": "Kept the cap"}},
            {"target": "cairn://p/prj/roadmap/db/journal", "mode": "decision",
             "payload": {"note": "The mode was a kind"}},
            {"target": "cairn://p/prj/roadmap/db/headlines", "mode": "append",
             "payload": {"line": "word ".repeat(60), "ref": "cairn://p/prj/7"}},
            {"target": "cairn://p/prj/roadmap/db/headlines", "mode": "append",
             "payload": {"line": format!("{}Padded headline", "\n".repeat(300)),
                         "ref": "cairn://p/prj/7"}},
            // A dotted key as a Gemini function call delivers it, quotes and all.
            {"target": "cairn://p/prj/roadmap/pages/board", "mode": "create",
             "payload": page(json!({"\"index.js\"": "export default () => null;"}))}
        ]}),
        ..request()
    };
    let raw = crate::mcp::handlers::write::handle_write(&orch, &request).await;
    let report: Value = serde_json::from_str(&raw).unwrap_or_else(|_| panic!("{raw}"));
    assert!(report.get("failures").is_none(), "{report}");
    let summaries: Vec<&str> = report["applied"]
        .as_array()
        .unwrap()
        .iter()
        .map(|applied| applied["summary"].as_str().unwrap())
        .collect();
    assert_eq!(summaries.len(), 5, "{report}");
    assert!(
        summaries[4]
            .contains("Adjusted: `changes[4].payload.files` `\"index.js\"` \u{2192} `index.js`"),
        "{}",
        summaries[4]
    );
    let board: Value =
        serde_json::from_str(&read(&orch, "cairn://p/prj/roadmap/pages/board?format=json").await)
            .unwrap();
    assert_eq!(
        board["files"],
        json!({"index.js": "export default () => null;"})
    );

    let rows = |table: &'static str| {
        let orch = &orch;
        async move {
            let rendered = read(
                orch,
                &format!("cairn://p/prj/roadmap/db/{table}?format=json"),
            )
            .await;
            let document: Value = serde_json::Deserializer::from_str(&rendered)
                .into_iter::<Value>()
                .next()
                .and_then(Result::ok)
                .unwrap_or_else(|| panic!("{rendered}"));
            document["rows"].as_array().unwrap().clone()
        }
    };
    let notes: Vec<(String, String)> = rows("journal")
        .await
        .iter()
        .map(|row| {
            (
                row["kind"].as_str().unwrap().to_string(),
                row["note"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    for expected in [
        ("decision".to_string(), "Kept the cap".to_string()),
        ("decision".to_string(), "The mode was a kind".to_string()),
    ] {
        assert!(notes.contains(&expected), "{notes:?}");
    }
    let lines: Vec<String> = rows("headlines")
        .await
        .iter()
        .map(|row| row["line"].as_str().unwrap().to_string())
        .collect();
    assert!(lines.contains(&"Padded headline".to_string()), "{lines:?}");
    let long = lines
        .iter()
        .find(|line| line.starts_with("word"))
        .unwrap_or_else(|| panic!("{lines:?}"));
    assert!(
        long.chars().count() <= 250 && long.ends_with('\u{2026}'),
        "{long}"
    );
}

async fn seed_run(orch: &Orchestrator, run_id: &str, job_id: &str) {
    orch.db
        .local
        .execute(
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
             VALUES (?1, 'p', ?2, 'live', 1, 1)",
            cairn_db::turso::params![run_id, job_id],
        )
        .await
        .unwrap();
}

pub(crate) async fn read(orch: &Orchestrator, uri: &str) -> String {
    crate::resources::read_cairn_resource(orch, &request(), uri).await
}

fn page(files: Value) -> Value {
    json!({ "title": "Board", "files": files })
}

fn index_js() -> Value {
    json!({ "index.js": "export default () => null;" })
}

async fn session_jobs(orch: &Orchestrator, thread: &str) -> Vec<String> {
    orch.db
        .local
        .query_all(
            format!(
                "SELECT j.id FROM jobs j JOIN threads t ON t.id = j.thread_id
                 WHERE t.name = ?1 AND {} ORDER BY j.created_at, j.rowid",
                crate::threads::SESSION_JOB_SHAPE
            ),
            cairn_db::turso::params![thread],
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn actor_rows(orch: &Orchestrator, uri: &str) -> Vec<(String, String, String)> {
    orch.db
        .local
        .query_all(
            "SELECT verb, outcome, actor_json FROM page_calls WHERE page_uri = ?1
             ORDER BY created_at, rowid",
            cairn_db::turso::params![uri],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap()
}

// ---- Data rules ----

#[test]
fn the_entry_must_be_a_js_module_among_the_files() {
    let html = json!({"title": "t", "entry": "index.html", "files": {"index.html": ""}});
    validate(&html).unwrap_err();

    let mjs = json!({"title": "t", "entry": "main.mjs", "files": {"main.mjs": ""}});
    validate(&mjs).unwrap();
}

#[test]
fn file_paths_follow_the_segment_grammar_and_never_climb() {
    for bad in [
        "../x.js",
        "a/../b.js",
        "./a.js",
        "a//b.js",
        "/a.js",
        "a b.js",
        "a/b?.js",
    ] {
        let data = json!({"title": "t", "entry": "index.js", "files": {"index.js": "", bad: ""}});
        validate(&data).unwrap_err();
    }
    let nested = json!({"title": "t", "entry": "index.js", "files": {"index.js": "", "lib/chart.v2_x-y.js": ""}});
    validate(&nested).unwrap();
}

#[test]
fn files_are_capped_at_one_mebibyte_in_total() {
    let half = "x".repeat(MAX_PAGE_BYTES / 2);
    let at_cap =
        json!({"title": "t", "entry": "index.js", "files": {"index.js": half, "b.js": half}});
    validate(&at_cap).unwrap();
    let over = json!({"title": "t", "entry": "index.js", "files": {"index.js": half, "b.js": format!("{half}x")}});
    validate(&over).unwrap_err();
}

#[test]
fn the_schema_shape_is_enforced() {
    let no_title = json!({"entry": "index.js", "files": {"index.js": ""}});
    validate(&no_title).unwrap_err();
    let stray = json!({"title": "t", "entry": "index.js", "files": {"index.js": ""}, "html": "x"});
    assert!(validate(&stray).is_err());
    let non_text = json!({"title": "t", "entry": "index.js", "files": {"index.js": 3}});
    assert!(validate(&non_text).is_err());
}

#[test]
fn manifest_writes_name_only_the_owning_threads_tables() {
    let page = |writes: Value| {
        json!({"title": "t", "entry": "index.js", "files": {"index.js": ""},
               "manifest": {"writes": writes}})
    };
    validate(&page(json!(["cairn:~/db/attempts", "cairn:~/db/notes"]))).unwrap();
    validate(&page(json!([]))).unwrap();
    for bad in [
        "cairn://p/cairn/t/db/attempts",
        "cairn:~/db/attempts/1",
        "cairn:~/db/attempts?where=a=1",
        "cairn:~/db/*",
        "cairn:~/db/schema",
        "cairn:~/db/",
    ] {
        validate(&page(json!([bad]))).unwrap_err();
    }
    validate(&page(json!(["cairn:~/db/a", "cairn:~/db/a"]))).unwrap_err();
    let many: Vec<String> = (0..33).map(|i| format!("cairn:~/db/t{i}")).collect();
    validate(&page(json!(many))).unwrap_err();
    assert!(validate(&page(json!("cairn:~/db/a"))).is_err());
}

/// A page reads only rows (tenet #1312): declaring network egress is refused
/// at write, and the refusal names the service pattern that replaces it.
#[tokio::test]
async fn a_page_declaring_manifest_network_is_refused_at_write_naming_services() {
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    write(
        &orch,
        uri,
        ChangeMode::Create,
        json!({"title": "Board", "files": index_js(),
               "manifest": {"network": {"hosts": ["api.github.com"]}}}),
    )
    .await
    .unwrap_err();
    // Nothing was stored, so a later patch has nothing to compose onto.
    assert!(write(&orch, uri, ChangeMode::Patch, json!({"title": "x"}))
        .await
        .is_err());
}

#[test]
fn page_names_are_short_lowercase_segments() {
    for good in ["release-board", "9"] {
        validate_page_name(good).unwrap();
    }
    for bad in ["", "-a", "Board", "a_b", "a.b", &"a".repeat(64)] {
        assert!(validate_page_name(bad).is_err(), "{bad}");
    }
}

#[test]
fn patch_merges_files_per_path_null_deletes_and_other_keys_replace() {
    let base = json!({"title": "Old", "description": "d", "entry": "index.js",
                      "files": {"index.js": "a", "chart.js": "b", "old.js": "c"}});
    let patched = compose(
        Some(&base),
        &json!({"title": "New", "description": null,
                "files": {"chart.js": "b2", "old.js": null, "new.js": "d"}}),
        true,
        "index.js",
    )
    .unwrap();
    assert_eq!(patched["title"], "New");
    assert!(patched.get("description").is_none());
    assert_eq!(
        patched["files"],
        json!({"index.js": "a", "chart.js": "b2", "new.js": "d"})
    );
    assert_eq!(patched["entry"], "index.js");

    compose(None, &json!({"files": {}}), true, "index.js").unwrap_err();
}

// ---- Store ----

/// A page reads with its owner's authority, so only the owner writes it.
#[tokio::test]
async fn only_the_owning_thread_or_the_drafts_own_node_writes_a_page() {
    let (orch, _) = seeded().await;
    let thread_page = "cairn://p/prj/roadmap/pages/board";

    crate::resources::mutations::dispatch_resource_change(
        &orch,
        &request(),
        0,
        &ChangeItem {
            target: thread_page.to_string(),
            mode: ChangeMode::Create,
            payload: Some(page(index_js())),
        },
        false,
    )
    .await
    .map(|change| change.summary)
    .expect_err("a write with no run identity is not taken for the operator");

    write_as(&orch, "node-run", thread_page, page(index_js()))
        .await
        .expect_err("an issue node cannot write a thread's page");
    write_as(
        &orch,
        "roadmap-run",
        "cairn://p/prj/devops/pages/board",
        page(index_js()),
    )
    .await
    .expect_err("a thread cannot write another thread's page");

    write_as(&orch, "roadmap-run", thread_page, page(index_js()))
        .await
        .expect("the owning thread writes its own page");

    let draft = "cairn://p/prj/7/1/builder/pages/sketch";
    write_as(&orch, "node-run", draft, page(index_js()))
        .await
        .expect("a node writes its own draft");
    write_as(&orch, "roadmap-run", draft, page(index_js()))
        .await
        .expect_err("a thread cannot write an issue node's draft");

    write_as(&orch, "no-such-run", thread_page, page(index_js()))
        .await
        .expect_err("a run that does not resolve is refused, not treated as the operator");
}

/// The thread pane asks its CURRENT session for a page by name; a page last
/// written under an earlier session must still resolve to its newest version.
#[tokio::test]
async fn a_named_lookup_on_the_current_session_finds_a_page_an_earlier_session_wrote() {
    let (orch, _) = seeded().await;
    write(
        &orch,
        "cairn://p/prj/roadmap/pages/board",
        ChangeMode::Create,
        page(json!({"index.js": "v1"})),
    )
    .await
    .unwrap();
    let first = session_jobs(&orch, "roadmap").await;
    orch.db
        .local
        .execute(
            "UPDATE jobs SET status = 'complete' WHERE id = ?1",
            cairn_db::turso::params![first[0].as_str()],
        )
        .await
        .unwrap();
    // Another page mints the next session without touching `board`.
    write(
        &orch,
        "cairn://p/prj/roadmap/pages/other",
        ChangeMode::Create,
        page(json!({"index.js": "x"})),
    )
    .await
    .unwrap();
    let sessions = session_jobs(&orch, "roadmap").await;
    assert_eq!(sessions.len(), 2);

    let found = named_artifact_for_job(&orch.db.local, &sessions[1], "pages/board")
        .await
        .unwrap()
        .expect("the current session resolves the thread's page");
    assert_eq!(found.job_id.as_deref(), Some(sessions[0].as_str()));
    assert_eq!(found.data["files"]["index.js"], "v1");

    assert!(
        named_artifact_for_job(&orch.db.local, "node-job", "pages/board")
            .await
            .unwrap()
            .is_none(),
        "a job that is not a thread session reads only its own chain"
    );
}

#[tokio::test]
async fn a_thread_page_continues_its_chain_across_a_new_session_job() {
    let (orch, emitter) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    write(
        &orch,
        uri,
        ChangeMode::Create,
        page(json!({"index.js": "v1", "util.js": "u"})),
    )
    .await
    .unwrap();
    let first_sessions = session_jobs(&orch, "roadmap").await;
    assert_eq!(first_sessions.len(), 1);
    assert!(
        emitter
            .events_named("db-change")
            .iter()
            .any(|event| event["table"] == "artifacts"),
        "a page write announces itself the way an artifact write does"
    );

    // The session ends; the next write mints a fresh one.
    orch.db
        .local
        .execute(
            "UPDATE jobs SET status = 'complete' WHERE id = ?1",
            cairn_db::turso::params![first_sessions[0].as_str()],
        )
        .await
        .unwrap();
    write(
        &orch,
        uri,
        ChangeMode::Patch,
        json!({"files": {"index.js": "v2", "util.js": null}}),
    )
    .await
    .unwrap();
    let sessions = session_jobs(&orch, "roadmap").await;
    assert_eq!(sessions.len(), 2, "the patch ran in a new session job");

    let rows: Vec<(String, i64, Option<String>, String)> = orch
        .db
        .local
        .query_all(
            "SELECT job_id, version, parent_version_id, id FROM artifacts
             WHERE output_name = 'pages/board' AND artifact_type = 'page' ORDER BY version",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?, row.opt_text(2)?, row.text(3)?)),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, sessions[0]);
    assert_eq!(rows[1].0, sessions[1]);
    assert_eq!(rows[1].1, 2, "version 2, not a restart at 1");
    assert_eq!(rows[1].2.as_deref(), Some(rows[0].3.as_str()));

    let json: Value =
        serde_json::from_str(&read(&orch, &format!("{uri}?format=json")).await).unwrap();
    assert_eq!(json["files"], json!({"index.js": "v2"}));
    let first: Value =
        serde_json::from_str(&read(&orch, &format!("{uri}?format=json&version=1")).await).unwrap();
    assert_eq!(first["files"]["util.js"], "u");
}

#[tokio::test]
async fn an_invalid_write_stores_nothing_and_mints_no_session() {
    let (orch, _) = seeded().await;
    // Creating a thread establishes its session; close it so a write that got
    // as far as storing would have to mint a new one.
    let sessions = session_jobs(&orch, "devops").await;
    for session in &sessions {
        orch.db
            .local
            .execute(
                "UPDATE jobs SET status = 'complete' WHERE id = ?1",
                cairn_db::turso::params![session.as_str()],
            )
            .await
            .unwrap();
    }
    write(
        &orch,
        "cairn://p/prj/devops/pages/board",
        ChangeMode::Create,
        json!({"title": "t", "files": {"app.js": ""}}),
    )
    .await
    .unwrap_err();
    assert_eq!(session_jobs(&orch, "devops").await, sessions);
    let stored = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM artifacts WHERE artifact_type = 'page'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(stored, Some(0));
}

#[tokio::test]
async fn a_draft_renders_on_its_node_and_only_promoted_thread_pages_are_indexed() {
    let (orch, _) = seeded().await;
    let draft = "cairn://p/prj/7/1/builder/pages/draft";
    write(
        &orch,
        draft,
        ChangeMode::Create,
        json!({"title": "Draft", "files": index_js(), "promoted": true}),
    )
    .await
    .unwrap();

    write(
        &orch,
        "cairn://p/prj/devops/pages/release-board",
        ChangeMode::Create,
        json!({"title": "Release board", "description": "Versions and merges", "files": index_js(), "promoted": true}),
    )
    .await
    .unwrap();
    write(
        &orch,
        "cairn://p/prj/roadmap/pages/scratch",
        ChangeMode::Create,
        json!({"title": "Scratch", "files": index_js()}),
    )
    .await
    .unwrap();
    // Promoted once, then un-promoted: the newest version decides.
    write(
        &orch,
        "cairn://p/prj/roadmap/pages/retired",
        ChangeMode::Create,
        json!({"title": "Retired", "files": index_js(), "promoted": true}),
    )
    .await
    .unwrap();
    write(
        &orch,
        "cairn://p/prj/roadmap/pages/retired",
        ChangeMode::Patch,
        json!({"promoted": false}),
    )
    .await
    .unwrap();

    let pages = list_project_pages(&orch.db.local, "p", &PageIndexFilter::default())
        .await
        .unwrap();
    assert_eq!(pages.len(), 1, "{pages:?}");
    let board = &pages[0];
    assert_eq!(board.name, "release-board");
    assert_eq!(board.thread_name, "devops");
    assert_eq!(board.uri, "cairn://p/prj/devops/pages/release-board");
    assert_eq!(board.description.as_deref(), Some("Versions and merges"));
    let wire = serde_json::to_value(board).unwrap();
    for key in [
        "name",
        "title",
        "description",
        "threadName",
        "threadId",
        "version",
        "updatedAt",
        "uri",
    ] {
        assert!(wire.get(key).is_some(), "PageSummary carries {key}");
    }

    let none = list_project_pages(
        &orch.db.local,
        "p",
        &PageIndexFilter {
            thread: Some("roadmap".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(none.is_empty());
    let searched = list_project_pages(
        &orch.db.local,
        "p",
        &PageIndexFilter {
            search: Some("MERGES".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(searched.len(), 1);
}

#[tokio::test]
async fn a_generic_artifact_write_cannot_create_a_page() {
    let (orch, _) = seeded().await;
    write(
        &orch,
        "cairn://p/prj/7/1/builder/page",
        ChangeMode::Create,
        page(index_js()),
    )
    .await
    .unwrap_err();
}

// ---- Bridged reads ----

fn thread_page() -> PageAddress {
    PageAddress::parse("cairn://p/prj/roadmap/pages/board").unwrap()
}

#[test]
fn row_targets_expand_against_the_owner_and_carry_the_row_cap_and_json() {
    let targets: Vec<String> = gate_targets(
        &thread_page(),
        &[
            "cairn:~/db/attempts?where=problem=two-sum&order=-created_at".into(),
            "cairn:~/db/attempts/7".into(),
            "cairn://db/issues?limit=5000".into(),
            "cairn://p/prj/devops/db/notes?limit=12&format=json".into(),
            "cairn:~/db?sql=SELECT * FROM attempts WHERE code LIKE '%x%'".into(),
        ],
    )
    .unwrap()
    .into_iter()
    .map(|target| target.uri)
    .collect();
    assert_eq!(
        targets,
        vec![
            "cairn://p/prj/roadmap/db/attempts?where=problem%3Dtwo-sum&order=-created_at&format=json",
            "cairn://p/prj/roadmap/db/attempts/7?format=json",
            "cairn://db/issues?limit=5000&format=json",
            "cairn://p/prj/devops/db/notes?limit=12&format=json",
            "cairn://p/prj/roadmap/db?format=json&sql=SELECT * FROM attempts WHERE code LIKE '%x%'",
        ]
    );
    let draft = PageAddress::parse("cairn://p/prj/7/1/builder/pages/draft").unwrap();
    gate_targets(&draft, &["cairn:~/db/attempts".into()]).unwrap_err();
}

#[test]
fn the_gate_admits_only_rows_and_names_the_service_pattern() {
    for refused in [
        "file:src/lib.rs",
        "https://api.github.com/x",
        "cairn://posts",
        "cairn:~/pages",
    ] {
        let error = gate_targets(&thread_page(), &[refused.to_string()]).unwrap_err();
        assert_eq!(error.len(), 1, "{refused}");
    }
    for catalog in ["cairn:~/db", "cairn:~/db/schema", "cairn://db"] {
        gate_targets(&thread_page(), &[catalog.to_string()]).unwrap_err();
    }
    gate_targets(&thread_page(), &["cairn://db/page_calls".into()]).unwrap_err();
    gate_targets(&thread_page(), &["cairn://p/other/roadmap/db/x".into()]).unwrap_err();
    // One refused target refuses the batch.
    assert!(gate_targets(
        &thread_page(),
        &["cairn:~/db/attempts".into(), "cairn:~/pages".into()]
    )
    .is_err());
}

#[test]
fn a_read_that_would_suspend_on_a_fence_becomes_an_error() {
    envelope_or_error(
        "Read suspended pending logical namespace approval; resume will continue once it is answered.",
    )
    .unwrap_err();
}

fn read_request(paths: &[&str], purpose: PageReadPurpose) -> PageReadRequest {
    PageReadRequest {
        project_id: "p".into(),
        page: "cairn://p/prj/roadmap/pages/board".into(),
        version: 1,
        paths: paths.iter().map(|p| p.to_string()).collect(),
        include_bodies: true,
        purpose,
        reader: PageReader::FrameViewer,
    }
}

#[tokio::test]
async fn page_read_answers_rows_as_the_owner_with_scopes_and_logs_each_call() {
    let (orch, _) = seeded_for_writes().await;
    let uri = WRITE_PAGE;
    let viewer = json!({"kind": "anonymous"});

    let response = page_read(
        &orch,
        &read_request(
            &[
                "cairn:~/db/attempts",
                "cairn://db/issues?where=status=active",
            ],
            PageReadPurpose::Read,
        ),
        &viewer,
    )
    .await
    .unwrap();
    assert_eq!(response["reminders"], json!([]));
    assert_eq!(
        response["scopes"],
        json!([
            {"store": "thread", "thread": "roadmap", "tables": ["attempts"]},
            {"store": "app", "tables": ["issues"]},
        ])
    );
    let envelope: cairn_common::read::ReadBatchEnvelope =
        serde_json::from_str(response["result"].as_str().unwrap()).unwrap();
    assert_eq!(
        envelope.segments[0].uri,
        "cairn://p/prj/roadmap/db/attempts?format=json"
    );
    let bodies = envelope.bodies.unwrap();
    assert!(bodies[0].trim_start().starts_with('{'), "{}", bodies[0]);
    assert!(bodies[1].contains("\"Draft work\""), "{}", bodies[1]);

    // A subscription's refreshes are covered by its opening row.
    page_read(
        &orch,
        &read_request(&["cairn:~/db/attempts"], PageReadPurpose::SubscribeOpen),
        &viewer,
    )
    .await
    .unwrap();
    page_read(
        &orch,
        &read_request(&["cairn:~/db/attempts"], PageReadPurpose::SubscribeRefresh),
        &viewer,
    )
    .await
    .unwrap();

    let refused = page_read(
        &orch,
        &read_request(
            &["cairn:~/db/attempts", "https://api.github.com/x"],
            PageReadPurpose::Read,
        ),
        &viewer,
    )
    .await
    .unwrap_err();
    assert!(matches!(refused, PageCallError::Refused(_)), "{refused:?}");
    page_read(
        &orch,
        &read_request(&["file:Cargo.toml"], PageReadPurpose::Read),
        &viewer,
    )
    .await
    .unwrap_err();

    let rows = actor_rows(&orch, uri).await;
    let shape: Vec<(&str, &str)> = rows
        .iter()
        .map(|(v, o, _)| (v.as_str(), o.as_str()))
        .collect();
    assert_eq!(
        shape,
        vec![
            ("read", "ok"),
            ("subscribe", "ok"),
            ("read", "refused"),
            ("read", "refused")
        ]
    );
    assert!(rows
        .iter()
        .all(|(_, _, actor)| actor == r#"{"kind":"anonymous"}"#));

    let missing = page_read(
        &orch,
        &PageReadRequest {
            version: 9,
            ..read_request(&["cairn:~/db/attempts"], PageReadPurpose::Read)
        },
        &viewer,
    )
    .await
    .unwrap_err();
    assert!(matches!(missing, PageCallError::BadRequest(_)));
}

/// A SQL read follows exactly the tables its statement reads, derived from the
/// store's catalog; one over the application database that reaches a table
/// outside the announced set is refused, so it can never sit stale.
#[tokio::test]
async fn a_sql_read_is_scoped_to_the_tables_it_reads() {
    let (orch, _) = seeded_for_writes().await;
    let viewer = json!({"kind": "anonymous"});
    let response = page_read(
        &orch,
        &read_request(
            &[
                "cairn:~/db?sql=SELECT a.problem FROM attempts a",
                "cairn://db?sql=SELECT i.title, COUNT(c.id) FROM issues i LEFT JOIN comments c ON c.issue_id = i.id GROUP BY i.id",
            ],
            PageReadPurpose::Read,
        ),
        &viewer,
    )
    .await
    .unwrap();
    assert_eq!(
        response["scopes"],
        json!([
            {"store": "thread", "thread": "roadmap", "tables": ["attempts"]},
            {"store": "app", "tables": ["comments", "issues"]},
        ])
    );

    let refused = page_read(
        &orch,
        &read_request(
            &["cairn://db?sql=SELECT * FROM page_calls"],
            PageReadPurpose::Read,
        ),
        &viewer,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&refused, PageCallError::Refused(why) if why.contains("`page_calls` is not an application table a page reads")),
        "{refused:?}"
    );
}

/// Give the seeded issue a description far larger than an agent's read budget.
async fn seed_large_issue(orch: &Orchestrator) -> String {
    let description = (0..20_000)
        .map(|index| format!("word{index}"))
        .collect::<Vec<_>>()
        .join(" ");
    orch.db
        .local
        .execute(
            "UPDATE issues SET description = ?1 WHERE id = 'i'",
            cairn_db::turso::params![description.clone()],
        )
        .await
        .unwrap();
    description
}

#[tokio::test]
async fn a_page_read_carries_a_body_past_the_agent_budget_whole() {
    let (orch, _) = seeded().await;
    write(
        &orch,
        "cairn://p/prj/roadmap/pages/board",
        ChangeMode::Create,
        page(index_js()),
    )
    .await
    .unwrap();
    let description = seed_large_issue(&orch).await;

    // An agent's read of the same target is windowed under its context budget.
    let agent = crate::mcp::handlers::read::handle_read_batch(
        &orch,
        &McpCallbackRequest {
            tool: "read_batch".to_string(),
            payload: json!({
                "paths": ["cairn://p/prj/7"],
                "include_bodies": true,
                "_cairn_origin": cairn_common::protocol::MODEL_FACING_ORIGIN,
            }),
            ..request()
        },
        &std::sync::Mutex::new(std::collections::HashMap::new()),
    )
    .await;
    let agent: cairn_common::read::ReadBatchEnvelope = serde_json::from_str(&agent).unwrap();
    assert!(agent.segments[0].truncated);

    let response = page_read(
        &orch,
        &read_request(&["cairn://db/issues/i"], PageReadPurpose::Read),
        &json!({"kind": "anonymous"}),
    )
    .await
    .unwrap();
    let envelope: cairn_common::read::ReadBatchEnvelope =
        serde_json::from_str(response["result"].as_str().unwrap()).unwrap();
    let segment = &envelope.segments[0];
    assert_eq!(segment.kind, cairn_common::read::SegmentKind::Resource);
    assert!(!segment.truncated);
    assert!(!segment.char_continuation);
    assert!(envelope.text.len() > cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES);
    assert!(envelope.bodies.unwrap()[0].contains(&description));
}

#[tokio::test]
async fn a_page_read_carries_a_large_target_without_a_size_refusal() {
    let (orch, _) = seeded().await;
    let description = seed_large_issue(&orch).await;

    let raw = super::read::dispatch_as_owner(&orch, &["cairn://p/prj/7".to_string()], true).await;
    let envelope = envelope_or_error(&raw).unwrap();
    let segment = &envelope.segments[0];
    assert_eq!(segment.kind, cairn_common::read::SegmentKind::Resource);
    assert!(!segment.truncated);
    assert!(!segment.char_continuation);
    assert!(envelope.bodies.unwrap()[0].contains(&description));
}

#[tokio::test]
async fn page_log_event_records_against_an_existing_version_only() {
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    write(&orch, uri, ChangeMode::Create, page(index_js()))
        .await
        .unwrap();
    let event = PageLogEvent {
        project_id: "p".into(),
        page: uri.into(),
        version: 1,
        verb: PageCallVerb::Diag,
        outcome: PageCallOutcome::Error,
        targets: Vec::new(),
        detail: "TypeError: x is undefined".into(),
    };
    page_log_event(&orch, &event, &json!({"kind": "anonymous"}))
        .await
        .unwrap();
    let log = read(&orch, &format!("{uri}/log?verb=diag")).await;
    assert!(log.contains("TypeError"), "{log}");

    let missing = page_log_event(
        &orch,
        &PageLogEvent {
            version: 2,
            ..event
        },
        &json!({"kind": "anonymous"}),
    )
    .await
    .unwrap_err();
    assert!(matches!(missing, PageCallError::BadRequest(_)));
}

#[tokio::test]
async fn the_log_keeps_the_newest_rows_per_page_and_truncates_detail() {
    let (orch, _) = seeded().await;
    let actor = json!({"kind": "anonymous"});
    for n in 0..5 {
        for uri in [
            "cairn://p/prj/roadmap/pages/a",
            "cairn://p/prj/roadmap/pages/b",
        ] {
            let detail = format!("call {n}");
            record_retaining(
                &orch.db.local,
                &PageCall {
                    project_id: "p",
                    page_artifact_id: "art",
                    page_uri: uri,
                    page_version: 1,
                    actor: &actor,
                    verb: PageCallVerb::Read,
                    targets: &[],
                    outcome: PageCallOutcome::Ok,
                    detail: &detail,
                },
                3,
            )
            .await
            .unwrap();
        }
    }
    for uri in [
        "cairn://p/prj/roadmap/pages/a",
        "cairn://p/prj/roadmap/pages/b",
    ] {
        let rows = list(&orch.db.local, uri, Some(50), None, None)
            .await
            .unwrap();
        let details: Vec<&str> = rows.iter().map(|row| row.detail.as_str()).collect();
        assert_eq!(details, vec!["call 4", "call 3", "call 2"], "{uri}");
    }

    let long = "é".repeat(DETAIL_MAX_BYTES);
    let cut = truncate_detail(&long);
    assert!(cut.len() <= DETAIL_MAX_BYTES && cut.ends_with("[truncated]"));
    assert_eq!(truncate_detail("short"), "short");
}

// ---------------------------------------------------------------------------
// page_write
// ---------------------------------------------------------------------------

const WRITE_PAGE: &str = "cairn://p/prj/roadmap/pages/board";
pub(crate) const ATTEMPTS: &str = "cairn://p/prj/roadmap/db/attempts";

pub(crate) fn operator() -> PageOperator {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
        PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus,
        VerificationStrength,
    };
    let actor = PrincipalRef::Machine {
        device_id: "device-1".to_string(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1,
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "device-1".to_string(),
        },
        verification,
        1,
        None,
    )
    .unwrap();
    PageOperator {
        appearance: AppearanceSnapshot::new(actor.clone(), evidence, Vec::new(), None).unwrap(),
        actor,
        log_actor: json!({"kind": "desktop_operator", "deviceId": "device-1"}),
    }
}

/// The roadmap thread with an `attempts` table, and a page declaring it.
pub(crate) async fn seeded_for_writes() -> (Orchestrator, Arc<CapturingEmitter>) {
    let (orch, emitter) = seeded().await;
    write(
        &orch,
        "cairn://p/prj/roadmap/db",
        ChangeMode::Patch,
        json!({"sql": "CREATE TABLE attempts(id INTEGER PRIMARY KEY, problem TEXT NOT NULL, code TEXT, result TEXT, created_at INTEGER); CREATE TABLE other(id INTEGER PRIMARY KEY, x TEXT)"}),
    )
    .await
    .unwrap();
    write(
        &orch,
        WRITE_PAGE,
        ChangeMode::Create,
        json!({"title": "Board", "files": index_js(),
               "manifest": {"writes": ["cairn:~/db/attempts"]}}),
    )
    .await
    .unwrap();
    (orch, emitter)
}

fn write_request(input: Value) -> PageWriteRequest {
    PageWriteRequest {
        project_id: "p".into(),
        page: WRITE_PAGE.into(),
        version: 1,
        input,
    }
}

fn insert(table: &str, row: Value) -> Value {
    json!({"target": format!("cairn:~/db/{table}"), "mode": "append", "payload": row})
}

pub(crate) async fn attempt_count(orch: &Orchestrator) -> usize {
    let rows = read(orch, &format!("{ATTEMPTS}?format=json")).await;
    // The JSON document leads the read; its affordance block follows it.
    let parsed: Value = serde_json::Deserializer::from_str(&rows)
        .into_iter::<Value>()
        .next()
        .and_then(Result::ok)
        .unwrap_or(Value::Null);
    parsed
        .get("rows")
        .and_then(Value::as_array)
        .map_or_else(|| panic!("unexpected rows read: {rows}"), Vec::len)
}

async fn write_log(orch: &Orchestrator) -> Vec<(String, String, Value)> {
    orch.db
        .local
        .query_all(
            "SELECT outcome, targets_json, actor_json FROM page_calls
             WHERE page_uri = ?1 AND verb = 'write' ORDER BY created_at, rowid",
            cairn_db::turso::params![WRITE_PAGE],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap()
        .into_iter()
        .map(|(outcome, targets, actor)| (outcome, targets, serde_json::from_str(&actor).unwrap()))
        .collect()
}

#[tokio::test]
async fn a_page_write_inserts_a_row_attributed_to_the_operator_through_the_page() {
    let (orch, emitter) = seeded_for_writes().await;
    let response = page_write(
        &orch,
        &write_request(json!({"changes": [insert("attempts",
            json!({"problem": "two-sum", "code": "x", "result": "ok"}))]})),
        &operator(),
    )
    .await
    .unwrap();
    assert_eq!(response["reminders"], json!([]));
    let report: Value = serde_json::from_str(response["result"].as_str().unwrap()).unwrap();
    let row = report["applied"][0]["data"]["uri"]
        .as_str()
        .unwrap_or_else(|| panic!("no row uri: {report}"))
        .to_string();
    assert_eq!(row, format!("{ATTEMPTS}/1"));
    assert!(read(&orch, &row).await.contains("two-sum"));

    let changes: Vec<Value> = emitter
        .events_named("db-change")
        .into_iter()
        .filter(|event| event.to_string().contains(&row))
        .collect();
    assert_eq!(changes.len(), 1, "{changes:?}");

    let log = write_log(&orch).await;
    assert_eq!(log.len(), 1);
    let (outcome, targets, actor) = &log[0];
    assert_eq!(outcome, "ok");
    assert_eq!(targets, &json!([row]).to_string());
    assert_eq!(actor["kind"], "desktop_operator");
    assert_eq!(
        actor["instrument"],
        json!({"page": WRITE_PAGE, "version": 1, "owner": "cairn://p/prj/roadmap"})
    );

    let journal = orch
        .db
        .local
        .query_all(
            "SELECT outcome, mutation, summary, principal_json, actor_principal_json,
                    appearance_snapshot_json FROM authorization_events",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.opt_text(4)?,
                    row.opt_text(5)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(journal.len(), 1, "{journal:?}");
    let (outcome, mutation, summary, principal, actor, appearance) = &journal[0];
    assert_eq!((outcome.as_str(), mutation.as_str()), ("direct", "create"));
    assert_eq!(summary, &row);
    let principal: Value = serde_json::from_str(principal).unwrap();
    assert_eq!(principal["run_id"], Value::Null);
    assert_eq!(
        principal["actor"],
        json!({"kind": "machine", "device_id": "device-1"})
    );
    assert_eq!(
        principal["instrument"],
        json!({"kind": "page", "page": WRITE_PAGE, "version": 1, "owner": "cairn://p/prj/roadmap"})
    );
    assert!(actor.as_deref().unwrap().contains("device-1"));
    assert!(appearance
        .as_deref()
        .unwrap()
        .contains("authenticated_desktop"));

    // patch and delete address the row the insert returned.
    for change in [
        json!({"target": "cairn:~/db/attempts/1", "mode": "patch", "payload": {"result": "fail"}}),
        json!({"target": "cairn:~/db/attempts/1", "mode": "delete"}),
    ] {
        let response = page_write(
            &orch,
            &write_request(json!({"changes": [change]})),
            &operator(),
        )
        .await
        .unwrap();
        let report: Value = serde_json::from_str(response["result"].as_str().unwrap()).unwrap();
        assert_eq!(report["applied"][0]["data"]["uri"], json!(row), "{report}");
    }
    assert_eq!(attempt_count(&orch).await, 0);
}

#[tokio::test]
async fn a_page_write_outside_its_manifest_is_refused_whole_and_logged() {
    let (orch, _) = seeded_for_writes().await;
    let good = insert("attempts", json!({"problem": "p"}));
    for (input, why) in [
        (
            json!({"changes": [insert("other", json!({"x": "1"}))]}),
            "manifest.writes",
        ),
        (
            json!({"changes": [{"target": "cairn:@/issues", "mode": "append", "payload": {"title": "t"}}]}),
            "manifest.writes",
        ),
        (
            json!({"changes": [{"target": "file:x", "mode": "create", "payload": {"content": ""}}]}),
            "file:",
        ),
        (
            json!({"changes": [{"target": "cairn:~/db", "mode": "patch", "payload": {"sql": "DELETE FROM attempts"}}]}),
            "manifest.writes",
        ),
        (
            json!({"changes": [{"target": "cairn:~/db/attempts", "mode": "patch", "payload": {"problem": "q"}}]}),
            "mode `patch`",
        ),
        (
            json!({"changes": [good.clone(), insert("other", json!({"x": "1"}))]}),
            "manifest.writes",
        ),
        (
            json!({"changes": [{"target": "cairn://p/prj/devops/db/attempts", "mode": "append", "payload": {}}]}),
            "manifest.writes",
        ),
        (
            json!({"changes": [good.clone()], "commit_msg": "x"}),
            "`commit_msg` is refused",
        ),
    ] {
        let refused = page_write(&orch, &write_request(input.clone()), &operator())
            .await
            .unwrap_err();
        let PageCallError::Refused(message) = &refused else {
            panic!("{input}: {refused:?}");
        };
        assert!(message.contains(why), "{input}: {message}");
    }
    assert_eq!(attempt_count(&orch).await, 0);
    let log = write_log(&orch).await;
    assert_eq!(log.len(), 8);
    assert!(log.iter().all(|(outcome, _, _)| outcome == "refused"));
}

#[tokio::test]
async fn a_page_appends_many_rows_and_deletes_the_rows_a_where_names() {
    let (orch, emitter) = seeded_for_writes().await;
    let response = page_write(
        &orch,
        &write_request(json!({"changes": [insert("attempts", json!({"rows": [
            {"problem": "a", "result": "ok"},
            {"problem": "b"},
            {"problem": "c"},
        ]}))]})),
        &operator(),
    )
    .await
    .unwrap();
    let report: Value = serde_json::from_str(response["result"].as_str().unwrap()).unwrap();
    assert_eq!(
        report["applied"][0]["data"]["uris"],
        json!([
            format!("{ATTEMPTS}/1"),
            format!("{ATTEMPTS}/2"),
            format!("{ATTEMPTS}/3")
        ]),
        "{report}"
    );
    assert_eq!(attempt_count(&orch).await, 3);
    // The call log names every row the bulk append wrote.
    let (_, targets, _) = write_log(&orch).await.pop().unwrap();
    assert_eq!(
        targets,
        json!([
            format!("{ATTEMPTS}/1"),
            format!("{ATTEMPTS}/2"),
            format!("{ATTEMPTS}/3")
        ])
        .to_string()
    );

    let before = emitter.events_named("db-change").len();
    let response = page_write(
        &orch,
        &write_request(json!({"changes": [
            {"target": "cairn:~/db/attempts?where=result=null", "mode": "delete"}
        ]})),
        &operator(),
    )
    .await
    .unwrap();
    let report: Value = serde_json::from_str(response["result"].as_str().unwrap()).unwrap();
    assert_eq!(
        report["applied"][0]["data"],
        json!({"count": 2}),
        "{report}"
    );
    assert_eq!(attempt_count(&orch).await, 1);
    let announced: Vec<Value> = emitter.events_named("db-change").split_off(before);
    assert!(
        announced
            .iter()
            .any(|event| event["dbTable"] == "attempts" && event["action"] == "delete"),
        "{announced:?}"
    );

    for change in [
        json!({"target": "cairn:~/db/attempts?limit=1", "mode": "delete"}),
        json!({"target": "cairn:~/db/attempts?where=problem=a", "mode": "append", "payload": {"problem": "x"}}),
        json!({"target": "cairn:~/db/other?where=x=1", "mode": "delete"}),
    ] {
        page_write(
            &orch,
            &write_request(json!({"changes": [change.clone()]})),
            &operator(),
        )
        .await
        .unwrap_err();
    }
    assert_eq!(attempt_count(&orch).await, 1);
}

#[tokio::test]
async fn a_superseded_version_and_a_draft_cannot_write() {
    let (orch, _) = seeded_for_writes().await;
    write(
        &orch,
        WRITE_PAGE,
        ChangeMode::Patch,
        json!({"title": "Board 2"}),
    )
    .await
    .unwrap();
    page_write(
        &orch,
        &write_request(json!({"changes": [insert("attempts", json!({"problem": "p"}))]})),
        &operator(),
    )
    .await
    .unwrap_err();
    assert_eq!(attempt_count(&orch).await, 0);

    write_as(
        &orch,
        "node-run",
        "cairn://p/prj/7/1/builder/pages/sketch",
        json!({"title": "Sketch", "files": index_js(),
               "manifest": {"writes": ["cairn:~/db/attempts"]}}),
    )
    .await
    .unwrap_err();
}

/// The write path's own floor, below the page gate: a request carrying a page
/// origin reaches nothing but its owner's rows, however it was built.
#[tokio::test]
async fn a_page_origin_reaches_only_its_owners_rows_in_the_write_path() {
    let (orch, _) = seeded_for_writes().await;
    let operator = operator();
    let origin = cairn_common::protocol::RowWriteOrigin {
        instrument: cairn_common::protocol::RowWriteInstrument::Page {
            page: WRITE_PAGE.to_string(),
            version: 1,
        },
        owner_thread_id: crate::threads::crud::list(&orch.db.local, "p")
            .await
            .unwrap()
            .into_iter()
            .find(|thread| thread.name == "roadmap")
            .unwrap()
            .id,
        owner: "cairn://p/prj/roadmap".to_string(),
        project_id: "p".to_string(),
        actor: operator.actor.clone(),
        appearance: operator.appearance.clone(),
    };
    let dispatch = |payload: Value| {
        let origin = origin.clone();
        let orch = &orch;
        async move {
            let request = McpCallbackRequest {
                tool: "write".to_string(),
                payload,
                origin: Some(cairn_common::protocol::DispatchOrigin::RowWrite(Box::new(
                    origin,
                ))),
                ..request()
            };
            let raw = crate::mcp::handlers::write::handle_write(orch, &request).await;
            serde_json::from_str::<Value>(&raw).unwrap_or_else(|_| panic!("{raw}"))
        }
    };
    for change in [
        // Operator-only: a tenet verdict, a settings section, a recipe.
        json!({"target": "cairn://p/prj/tenets/1", "mode": "patch", "payload": {"verdict": "approved"}}),
        json!({"target": "cairn://settings", "mode": "patch", "payload": {"models": {}}}),
        json!({"target": "cairn://recipes/build", "mode": "patch", "payload": {"description": "x"}}),
        // Raw SQL, a deictic that would need a run, a file.
        json!({"target": "cairn://p/prj/roadmap/db", "mode": "patch", "payload": {"sql": "DELETE FROM attempts"}}),
        json!({"target": "cairn:~/db/attempts", "mode": "append", "payload": {"problem": "p"}}),
        json!({"target": "file:x", "mode": "create", "payload": {"content": ""}}),
        // Another thread's rows.
        json!({"target": "cairn://p/prj/devops/db/attempts", "mode": "append", "payload": {"problem": "p"}}),
    ] {
        let report = dispatch(json!({"changes": [change.clone()]})).await;
        assert_eq!(report["applied"], json!([]), "{change}: {report}");
        assert!(
            report["failures"].as_array().is_some_and(|f| !f.is_empty()),
            "{change}: {report}"
        );
    }
    let committed =
        dispatch(json!({"changes": [insert("attempts", json!({}))], "commit_msg": "x"})).await;
    assert_eq!(committed["applied"], json!([]), "{committed}");

    // And it does reach its owner's rows.
    let owned = dispatch(
        json!({"changes": [{"target": ATTEMPTS, "mode": "append", "payload": {"problem": "p"}}]}),
    )
    .await;
    assert_eq!(
        owned["applied"][0]["data"]["uri"],
        json!(format!("{ATTEMPTS}/1")),
        "{owned}"
    );
}

/// The instrument is the door's, never the caller's: a page write naming
/// another instrument, in its input or in a change, is refused whole, and an
/// admitted page write is journaled through the page.
#[tokio::test]
async fn a_page_write_cannot_name_its_own_instrument() {
    let (orch, _) = seeded_for_writes().await;
    for input in [
        json!({"changes": [insert("attempts", json!({"problem": "p"}))], "instrument": "browser"}),
        json!({"changes": [{"target": "cairn:~/db/attempts", "mode": "append",
                             "payload": {"problem": "p"}, "instrument": "db_browser"}]}),
    ] {
        let refused = page_write(&orch, &write_request(input.clone()), &operator())
            .await
            .unwrap_err();
        assert!(
            matches!(&refused, PageCallError::Refused(message) if message.contains("`instrument`")),
            "{input}: {refused:?}"
        );
    }
    assert_eq!(attempt_count(&orch).await, 0);
}

/// Without an origin, a run-less row write is still refused: the origin is
/// the only thing that lends a request owner standing, and JSON cannot carry
/// one (see `cairn_common::protocol`'s tests).
#[tokio::test]
async fn a_runless_row_write_without_an_origin_is_refused() {
    let (orch, _) = seeded_for_writes().await;
    let forged: McpCallbackRequest = serde_json::from_value(json!({
        "cwd": "",
        "tool": "write",
        "payload": {"changes": [{"target": ATTEMPTS, "mode": "append", "payload": {"problem": "p"}}]},
        "origin": {"RowWrite": {"instrument": {"Page": {"page": WRITE_PAGE}}}},
    }))
    .unwrap();
    assert!(forged.origin.is_none());
    let raw = crate::mcp::handlers::write::handle_write(&orch, &forged).await;
    let report: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(report["applied"], json!([]));
    assert_eq!(attempt_count(&orch).await, 0);
}

// ---- Services ----

#[test]
fn manifest_services_are_ids_or_thread_service_uris_declared_once() {
    let with = |services: Value| json!({"title": "Board", "files": index_js(), "manifest": {"services": services}});
    assert!(validate(&with(json!(["echo", "judge-2"]))).is_ok());
    for bad in [json!(["Echo"]), json!(["../x"]), json!(["echo", "echo"])] {
        assert!(validate(&with(bad.clone())).is_err(), "{bad}");
    }
    let many: Vec<String> = (0..17).map(|n| format!("s{n}")).collect();
    assert!(validate(&with(json!(many))).is_err());

    assert!(validate(&with(json!([
        "echo",
        "cairn://p/prj/roadmap/services/tutor"
    ])))
    .is_ok());
    for bad in [
        json!(["cairn://p/prj/roadmap/pages/tutor"]),
        json!(["cairn://p/prj/services/echo"]),
        json!(["cairn://p/prj/roadmap/services/Tutor"]),
        json!([
            "cairn://p/prj/roadmap/services/tutor",
            "cairn://p/PRJ/roadmap/services/tutor"
        ]),
    ] {
        assert!(validate(&with(bad.clone())).is_err(), "{bad}");
    }
}

#[tokio::test]
async fn a_page_reaches_only_the_services_its_manifest_declares_and_every_call_is_logged() {
    let (orch, _) = seeded().await;
    let (host, _) = crate::project_services::supervisor::tests::install_fakes(&orch);
    let declared = "cairn://p/prj/roadmap/pages/board";
    write(
        &orch,
        declared,
        ChangeMode::Create,
        json!({"title": "Board", "files": index_js(), "manifest": {"services": ["echo", "judge"]}}),
    )
    .await
    .unwrap();
    let plain = "cairn://p/prj/roadmap/pages/plain";
    write(&orch, plain, ChangeMode::Create, page(index_js()))
        .await
        .unwrap();
    let viewer = json!({"kind": "desktop_operator", "deviceId": "device-1"});
    let call = |page: &str, service: &str, params: Value| PageServiceRequest {
        project_id: "p".into(),
        page: page.into(),
        version: 1,
        service: service.into(),
        method: "echo".into(),
        params,
    };

    let answered = page_service(&orch, &call(declared, "echo", json!({"hi": 1})), &viewer)
        .await
        .unwrap();
    assert_eq!(answered["ok"], true, "{answered}");
    assert_eq!(answered["value"]["params"], json!({"hi": 1}));

    // The service sees a page caller: the owning thread as context, the page
    // as the instrument, and only the viewer's classification.
    let frame = &host.frames_of("call")[0];
    assert_eq!(frame["caller"]["kind"], "page");
    assert_eq!(frame["caller"]["actingFor"], "cairn://p/prj/roadmap");
    assert_eq!(frame["caller"]["instrument"]["page"], declared);
    assert_eq!(
        frame["caller"]["viewer"],
        json!({"kind": "desktop_operator"})
    );

    let undeclared = page_service(&orch, &call(plain, "echo", json!({})), &viewer)
        .await
        .unwrap();
    assert_eq!(undeclared["error"]["code"], "not_declared", "{undeclared}");
    let unknown = page_service(&orch, &call(declared, "judge", json!({})), &viewer)
        .await
        .unwrap();
    assert_eq!(unknown["error"]["code"], "unknown_service", "{unknown}");
    let oversized = page_service(
        &orch,
        &call(declared, "echo", json!("x".repeat(1024 * 1024 + 1))),
        &viewer,
    )
    .await
    .unwrap();
    assert_eq!(oversized["error"]["code"], "params_too_large");
    assert_eq!(
        host.frames_of("call").len(),
        1,
        "no refused call reached the service"
    );

    let shape = |rows: Vec<(String, String, String)>| {
        rows.into_iter()
            .map(|(verb, outcome, _)| (verb, outcome))
            .collect::<Vec<_>>()
    };
    let service_ok = ("service".to_string(), "ok".to_string());
    let service_refused = ("service".to_string(), "refused".to_string());
    assert_eq!(
        shape(actor_rows(&orch, declared).await),
        vec![service_ok, service_refused.clone(), service_refused.clone()]
    );
    assert_eq!(shape(actor_rows(&orch, plain).await), vec![service_refused]);
}

// ---- The reader's grants ----

/// The absence of a representable grant never selects the owner's authority.
#[tokio::test]
async fn a_reader_whose_grants_cannot_be_represented_is_refused_every_read() {
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    write(&orch, uri, ChangeMode::Create, page(index_js()))
        .await
        .unwrap();
    let reader = PageReader::for_request(
        &orch,
        &McpCallbackRequest {
            run_id: Some("no-such-run".into()),
            ..request()
        },
    )
    .await;
    assert!(
        matches!(reader, PageReader::Unrepresentable(_)),
        "{reader:?}"
    );
    let refused = page_read(
        &orch,
        &PageReadRequest {
            reader,
            ..read_request(&["cairn://db/issues"], PageReadPurpose::Read)
        },
        &json!({"kind": "anonymous"}),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&refused, PageCallError::Refused(why) if why.contains("does not resolve to an agent")),
        "{refused:?}"
    );
    let rows = actor_rows(&orch, uri).await;
    assert_eq!(
        rows.last().map(|(v, o, _)| (v.as_str(), o.as_str())),
        Some(("read", "refused"))
    );
}

#[tokio::test]
async fn an_agent_reader_is_recorded_as_the_viewer() {
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    write(&orch, uri, ChangeMode::Create, page(index_js()))
        .await
        .unwrap();
    let reader = PageReader::for_request(
        &orch,
        &McpCallbackRequest {
            run_id: Some("node-run".into()),
            ..request()
        },
    )
    .await;
    page_read(
        &orch,
        &PageReadRequest {
            reader,
            ..read_request(&["cairn://db/issues"], PageReadPurpose::Read)
        },
        &json!({"kind": "anonymous"}),
    )
    .await
    .unwrap();
    let log = read(&orch, &format!("{uri}/log")).await;
    assert!(
        log.contains("viewer: agent cairn://p/prj/7/1/builder"),
        "{log}"
    );
}

// ---- Rendered reads (real bun, real confinement) ----

/// Whether this host can confine the render child. A process that cannot nest
/// a Seatbelt profile is the declared `nested-sandbox-exec` gap, recorded as a
/// skip. Any other host that cannot confine fails the test: a Linux lane
/// without Landlock and seccomp is broken, not exempt, and no declarable reason
/// describes it.
fn renders_here(test: &str) -> bool {
    let here = cairn_sandbox::nested_sandbox_here();
    if here.declines() {
        eprintln!("skipping {test}: {}", here.detail());
        cairn_common::skip_ledger::record_skip(test, "nested-sandbox-exec");
        return false;
    }
    if let Err(why) = cairn_sandbox::IsolatedChild::availability() {
        panic!("{test} needs a host that can confine a rendered page: {why}");
    }
    true
}

fn agent_request() -> McpCallbackRequest {
    McpCallbackRequest {
        run_id: Some("node-run".into()),
        ..request()
    }
}

async fn read_as_agent(orch: &Orchestrator, uri: &str) -> String {
    crate::resources::read_cairn_resource(orch, &agent_request(), uri).await
}

async fn write_page_source(
    orch: &Orchestrator,
    uri: &str,
    mode: ChangeMode,
    title: &str,
    files: Value,
) {
    write(orch, uri, mode, json!({ "title": title, "files": files }))
        .await
        .unwrap();
}

const BOARD: &str = r#"import { html, Page, Section, Stat, DataTable, Freshness, useRows } from "@cairn/page-kit";
export default function Board() {
  const issues = useRows("issues", { where: { status: "active" }, order: "number" }, { store: "app" });
  return html`<${Page} title="Fixture board" actions=${html`<${Freshness} ...${issues} />`}>
    <${Section} title="Issues" chip=${String(issues.rows.length)}>
      <${Stat} label="Active" value=${issues.rows.length} detail="in the app database" />
      <${DataTable} columns=${["number", "title"]} rows=${issues.rows} />
    <//>
  <//>`;
}
"#;

#[tokio::test]
async fn a_page_renders_as_text_for_the_agent_that_reads_it() {
    if !renders_here("a_page_renders_as_text_for_the_agent_that_reads_it") {
        return;
    }
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    write_page_source(
        &orch,
        uri,
        ChangeMode::Create,
        "Board",
        json!({ "index.js": BOARD }),
    )
    .await;

    let body = read_as_agent(&orch, uri).await;
    assert!(body.contains("Draft work"), "{body}");
}

#[tokio::test]
async fn a_version_renders_as_it_was() {
    if !renders_here("a_version_renders_as_it_was") {
        return;
    }
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    let titled = |title: &str| json!({ "index.js": format!("import {{ html, Page }} from \"@cairn/page-kit\";\nexport default () => html`<${{Page}} title=\"{title}\" />`;\n") });
    write_page_source(&orch, uri, ChangeMode::Create, "Board", titled("First")).await;
    write_page_source(&orch, uri, ChangeMode::Patch, "Board", titled("Second")).await;
    let first = read_as_agent(&orch, &format!("{uri}?version=1")).await;
    assert!(
        first.contains("# First") && first.contains("v1 of 2"),
        "{first}"
    );
    let latest = read_as_agent(&orch, uri).await;
    assert!(
        latest.contains("# Second") && latest.contains("v2 of 2"),
        "{latest}"
    );
}

/// A rendered read never writes: a page that writes on mount renders as a
/// failure naming the refused write, the table stays empty, and the log has
/// the refused write with the reading agent as its actor.
#[tokio::test]
async fn a_headless_render_of_a_page_that_writes_fails_with_the_write_refused() {
    if !renders_here("a_headless_render_of_a_page_that_writes_fails_with_the_write_refused") {
        return;
    }
    let (orch, _) = seeded_for_writes().await;
    let source = r#"import { html, Page, Text, insert, useEffect, useState } from "@cairn/page-kit";
export default function Recorder() {
  const [saved, setSaved] = useState("not yet");
  useEffect(() => {
    insert("attempts", { problem: "two-sum" }).then(setSaved, () => setSaved("refused, carrying on"));
  }, []);
  return html`<${Page} title="Recorder"><${Text}>${saved}<//><//>`;
}
"#;
    write(
        &orch,
        WRITE_PAGE,
        ChangeMode::Patch,
        json!({ "files": { "index.js": source } }),
    )
    .await
    .unwrap();

    let body = read_as_agent(&orch, WRITE_PAGE).await;
    assert!(
        body.contains(
            "Page failed: a headless render cannot write (write to cairn:~/db/attempts refused)"
        ),
        "{body}"
    );
    assert!(!body.contains("carrying on"), "{body}");
    assert_eq!(attempt_count(&orch).await, 0);
    let log = read(&orch, &format!("{WRITE_PAGE}/log?verb=write")).await;
    assert!(log.contains("write · refused"), "{log}");
    assert!(
        log.contains("viewer: agent cairn://p/prj/7/1/builder"),
        "{log}"
    );
}

/// Only the invoke handler's path builds a page-write origin: the headless
/// renderer, the read path, and every other module have no way to make a
/// request that writes as the operator: the one builder is `row_writes`, which
/// only the page and database-browser doors call.
#[test]
fn only_row_writes_builds_a_row_write_origin() {
    fn visit(dir: &std::path::Path, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(&path, found);
            } else if path.extension().is_some_and(|ext| ext == "rs")
                && std::fs::read_to_string(&path)
                    .unwrap()
                    .contains("DispatchOrigin::RowWrite(")
            {
                found.push(path.display().to_string());
            }
        }
    }
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    visit(&src, &mut found);
    found.sort();
    let expected: Vec<String> = ["pages/tests.rs", "row_writes.rs"]
        .iter()
        .map(|file| src.join(file).display().to_string())
        .collect();
    assert_eq!(found, expected);
}

async fn render_page(
    orch: &Orchestrator,
    uri: &str,
    settle: std::time::Duration,
    answerer: &dyn PageCallAnswerer,
) -> super::headless::RenderedPage {
    let address = PageAddress::parse(uri).unwrap();
    let (_, row) = super::store::load_page(&orch.db.local, &address, None)
        .await
        .unwrap()
        .unwrap();
    render(
        orch,
        RenderRequest {
            address: &address,
            project_id: "p",
            row: &row,
            reader: PageReader::Operator,
        },
        RenderLimits { settle },
        answerer,
    )
    .await
}

/// A one-shot read of anything but rows (here another page, which would also
/// start a render inside a render) is refused, and the rendered body lists the
/// refusal with the pattern that replaces it.
#[tokio::test]
async fn a_rendered_page_reading_anything_but_rows_lists_the_refusal() {
    if !renders_here("a_rendered_page_reading_anything_but_rows_lists_the_refusal") {
        return;
    }
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    let source = r#"import { html, Page, Text, cairn, useEffect, useState } from "@cairn/page-kit";
export default function Board() {
  const [said, setSaid] = useState("reading");
  useEffect(() => {
    cairn.read("cairn:~/pages/other").then(() => setSaid("read it"), () => setSaid("refused"));
  }, []);
  return html`<${Page} title="Board"><${Text}>${said}<//><//>`;
}
"#;
    write_page_source(
        &orch,
        uri,
        ChangeMode::Create,
        "Board",
        json!({ "index.js": source }),
    )
    .await;
    let body = read_as_agent(&orch, uri).await;
    assert!(
        body.contains("refused") && !body.contains("read it"),
        "{body}"
    );
}

/// A page that probes the OS directly, past the host's lockdown: bun's own
/// module reads a file, connects over TCP and over a unix socket, and spawns a
/// process. It renders what each attempt got as one JSON line.
#[cfg(unix)]
fn os_probe_page(canary: &Path, port: u16, socket: &str, bun: &Path) -> String {
    format!(
        r#"import {{ html, Page, Text, useEffect, useState }} from "@cairn/page-kit";
const B = import.meta.require("bun");
const attempts = {{}};
const refused = (error) => "refused: " + ((error && error.code) || String(error));
function connect(options) {{
  return new Promise((resolve) => {{
    const socket = {{ open(s) {{ s.end(); resolve("REACHED"); }}, data() {{}}, error(_s, error) {{ resolve(refused(error)); }}, connectError(_s, error) {{ resolve(refused(error)); }} }};
    try {{ B.connect({{ ...options, socket }}).catch((error) => resolve(refused(error))); }} catch (error) {{ resolve(refused(error)); }}
  }});
}}
async function probe() {{
  try {{ attempts.read = await B.file({canary:?}).text(); }} catch (error) {{ attempts.read = refused(error); }}
  attempts.tcp = await connect({{ hostname: "127.0.0.1", port: {port} }});
  attempts.unix = await connect({{ unix: {socket:?} }});
  try {{
    const child = B.spawnSync({{ cmd: [{bun:?}, "-e", "0"] }});
    attempts.spawn = child.success ? "REACHED" : "exited " + child.exitCode;
  }} catch (error) {{ attempts.spawn = refused(error); }}
  console.error("probe " + JSON.stringify(attempts));
}}
export default function Probe() {{
  const [done, setDone] = useState(false);
  useEffect(() => {{ probe().then(() => setDone(true)); }}, []);
  return html`<${{Page}} title="Probe"><${{Text}}>${{done ? JSON.stringify(attempts) : "probing"}}<//><//>`;
}}
"#
    )
}

/// The attempts an [`os_probe_page`] rendered, parsed from its JSON line.
#[cfg(unix)]
fn probe_attempts(markdown: &str) -> Value {
    let line = markdown
        .lines()
        .find(|line| line.trim_start().starts_with("{\"read\""))
        .unwrap_or_else(|| panic!("no probe line in:\n{markdown}"));
    serde_json::from_str(line.trim()).unwrap_or_else(|error| panic!("{error}: {line}"))
}

/// Run the render host with no confinement at all and return what it rendered:
/// the negative control proving a probe CAN reach what the sandbox refuses.
#[cfg(unix)]
async fn render_unconfined(files: Value) -> String {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let bundle = crate::runtime::page_render_bundle().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let mut child = tokio::process::Command::new(crate::env::resolve_sidecar("bun"))
        .args(["--smol", "--no-install"])
        .arg(bundle.join(crate::runtime::PAGE_RENDER_HOST))
        .env_clear()
        .env("HOME", scratch.path())
        .env("TMPDIR", scratch.path())
        .current_dir(scratch.path())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let init = json!({
        "page": {
            "uri": "cairn://p/prj/roadmap/pages/board",
            "name": "board",
            "version": 1,
            "entry": "index.js",
            "files": files,
            "home": { "thread": "roadmap", "project": "prj" },
        },
        "settleMs": 5000,
    });
    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(format!("{init}\n").as_bytes())
        .await
        .unwrap();
    let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let rendered = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            let Ok(message) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            match message["type"].as_str() {
                Some("rendered") => {
                    return message["markdown"].as_str().unwrap_or_default().to_string()
                }
                Some("failed") => panic!("the unconfined render failed: {message}"),
                _ => {}
            }
        }
        panic!("the unconfined host exited without rendering");
    })
    .await
    .expect("the unconfined render finishes");
    drop(stdin);
    rendered
}

/// Connections waiting on a listener, accepted and counted without blocking.
#[cfg(unix)]
fn pending_connections<S>(accept: impl Fn() -> std::io::Result<S>) -> usize {
    let mut count = 0;
    while accept().is_ok() {
        count += 1;
    }
    count
}

/// The confinement, measured from inside a page at the OS: a file read and a
/// spawn fail with an OS error, neither listener receives a connection, and
/// the canary never reaches the body. The same page with no confinement
/// reaches all four, so the test fails if the sandbox does nothing. The
/// connects are judged at the listeners because bun names any failed connect
/// ECONNREFUSED, even when the kernel refused the socket itself.
#[cfg(unix)]
#[tokio::test]
async fn a_rendered_page_cannot_reach_the_network_or_read_outside_its_allow_list() {
    if !renders_here("a_rendered_page_cannot_reach_the_network_or_read_outside_its_allow_list") {
        return;
    }
    let outside = tempfile::tempdir().unwrap();
    let canary = outside.path().join("canary");
    std::fs::write(&canary, "CANARY-5514-SECRET").unwrap();
    let canary = canary.canonicalize().unwrap();
    let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = tcp.local_addr().unwrap().port();
    // A unix listener the unconfined control can reach. On Linux it is an
    // abstract socket: the worktree fence a check lane runs in refuses making
    // a socket file, and an abstract name needs none.
    #[cfg(target_os = "linux")]
    let (socket, _unix) = {
        use std::os::linux::net::SocketAddrExt;
        let name = format!("cairn-page-probe-{}", std::process::id());
        let address = std::os::unix::net::SocketAddr::from_abstract_name(name.as_bytes()).unwrap();
        let listener = std::os::unix::net::UnixListener::bind_addr(&address).unwrap();
        (format!("\0{name}"), listener)
    };
    // Elsewhere a short path under /tmp: a socket path is capped near 104
    // bytes, which a check lane's temp directory exceeds.
    #[cfg(all(unix, not(target_os = "linux")))]
    let short = tempfile::Builder::new()
        .prefix("pg")
        .tempdir_in("/tmp")
        .unwrap();
    #[cfg(all(unix, not(target_os = "linux")))]
    let (socket, _unix) = {
        let path = short.path().canonicalize().unwrap().join("s.sock");
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        (path.to_string_lossy().into_owned(), listener)
    };
    let bun = std::path::PathBuf::from(crate::env::resolve_sidecar("bun"))
        .canonicalize()
        .unwrap();
    let files = json!({ "index.js": os_probe_page(&canary, port, &socket, &bun) });
    tcp.set_nonblocking(true).unwrap();
    _unix.set_nonblocking(true).unwrap();
    let tcp_connections = || pending_connections(|| tcp.accept());
    let unix_connections = || pending_connections(|| _unix.accept());

    let started = std::time::Instant::now();
    let control = probe_attempts(&render_unconfined(files.clone()).await);
    eprintln!("unconfined control rendered in {:?}", started.elapsed());
    assert_eq!(
        control,
        json!({ "read": "CANARY-5514-SECRET", "tcp": "REACHED", "unix": "REACHED", "spawn": "REACHED" }),
        "unconfined, every probe must reach its target, or the confined run proves nothing"
    );
    assert!(
        tcp_connections() >= 1,
        "the control's TCP connect reached the listener"
    );
    assert!(
        unix_connections() >= 1,
        "the control's unix connect reached the listener"
    );

    let started = std::time::Instant::now();
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    write_page_source(&orch, uri, ChangeMode::Create, "Board", files).await;
    eprintln!("seeded in {:?}", started.elapsed());
    let started = std::time::Instant::now();
    let body = read_as_agent(&orch, uri).await;
    eprintln!("confined render in {:?}", started.elapsed());
    assert!(
        !body.contains("CANARY-5514-SECRET"),
        "the canary reached the body:\n{body}"
    );
    let attempts = probe_attempts(&body);
    for probe in ["read", "spawn"] {
        let got = attempts[probe].as_str().unwrap_or_default();
        assert!(
            ["refused: EPERM", "refused: EACCES"].contains(&got),
            "{probe} was not refused by the OS ({got}):\n{body}"
        );
    }
    for probe in ["tcp", "unix"] {
        let got = attempts[probe].as_str().unwrap_or_default();
        assert!(
            got.starts_with("refused: "),
            "{probe} connected ({got}):\n{body}"
        );
    }
    assert_eq!(
        tcp_connections(),
        0,
        "the confined page reached the TCP listener"
    );
    assert_eq!(
        unix_connections(),
        0,
        "the confined page reached the unix listener"
    );
}

/// Answers every read, after the page has stopped listening, with a body far
/// larger than a pipe buffer.
struct LateAndLarge;

impl PageCallAnswerer for LateAndLarge {
    fn answer<'a>(
        &'a self,
        _orch: &'a Orchestrator,
        _request: PageReadRequest,
        _viewer: &'a Value,
    ) -> futures_util::future::BoxFuture<'a, Result<Value, PageCallError>> {
        Box::pin(async move {
            tokio::time::sleep(std::time::Duration::from_millis(400)).await;
            Ok(json!({ "result": "x".repeat(4 << 20), "reminders": [] }))
        })
    }
}

/// A page that blocks its own main thread without spending CPU never drains
/// its stdin; the render is still stopped at a bound instead of pinning the
/// runner on a write to the child.
#[tokio::test]
async fn a_page_that_stops_reading_its_results_is_stopped_not_waited_on() {
    if !renders_here("a_page_that_stops_reading_its_results_is_stopped_not_waited_on") {
        return;
    }
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    let source = r#"import { html, Page, Text, useEffect, useRows } from "@cairn/page-kit";
export default function Stuck() {
  const reads = Array.from({ length: 12 }, (_, i) => useRows("issues", { offset: i }, { store: "app" }));
  useEffect(() => { setTimeout(() => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0), 100); }, []);
  return html`<${Page} title="Stuck"><${Text}>${reads.filter((read) => read.loading).length}<//><//>`;
}
"#;
    write_page_source(
        &orch,
        uri,
        ChangeMode::Create,
        "Board",
        json!({ "index.js": source }),
    )
    .await;
    let started = std::time::Instant::now();
    let rendered = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        render_page(
            &orch,
            uri,
            std::time::Duration::from_millis(500),
            &LateAndLarge,
        ),
    )
    .await
    .expect("a render whose page stopped reading must not hang");
    assert!(
        matches!(&rendered.outcome, RenderOutcome::Stopped { message } if message.contains("(stopped)")),
        "{:?}",
        rendered.outcome
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "{:?}",
        started.elapsed()
    );
}

/// A reader whose grants cannot be represented sees the refusal in the body,
/// never the owner's content.
#[tokio::test]
async fn an_unrepresentable_reader_sees_refusals_not_the_owners_content() {
    if !renders_here("an_unrepresentable_reader_sees_refusals_not_the_owners_content") {
        return;
    }
    let (orch, _) = seeded().await;
    let uri = "cairn://p/prj/roadmap/pages/board";
    write_page_source(
        &orch,
        uri,
        ChangeMode::Create,
        "Board",
        json!({ "index.js": BOARD }),
    )
    .await;
    let body = crate::resources::read_cairn_resource(
        &orch,
        &McpCallbackRequest {
            run_id: Some("no-such-run".into()),
            ..request()
        },
        uri,
    )
    .await;
    assert!(
        !body.contains("Draft work"),
        "owner-authority content reached the reader:\n{body}"
    );
    assert!(body.contains("### Refused reads"), "{body}");
    assert!(body.contains("does not resolve to an agent"), "{body}");
}

/// cairn/5524, through the resource surface: a thread writes a service and
/// the write deploys it; a page on the same thread declares it by address and
/// renders its reply; another thread neither calls nor writes it; a patch of
/// `main.ts` is generation 2; and reading the service says whether it runs
/// and what it last said.
#[tokio::test]
async fn a_thread_writes_a_service_its_own_page_calls_and_a_patch_redeploys() {
    let (orch, _) = seeded().await;
    let (host, _) = crate::project_services::supervisor::tests::install_fakes(&orch);
    let service = "cairn://p/prj/roadmap/services/tutor";
    write(
        &orch,
        service,
        ChangeMode::Create,
        json!({"title": "Tutor", "files": {"main.ts": "serve({methods: {echo: (p) => p}})"}}),
    )
    .await
    .unwrap();

    let page_uri = "cairn://p/prj/roadmap/pages/lesson";
    write(
        &orch,
        page_uri,
        ChangeMode::Create,
        json!({"title": "Lesson", "files": index_js(), "manifest": {"services": [service]}}),
    )
    .await
    .unwrap();
    let viewer = json!({"kind": "desktop_operator"});
    let call = |page: &str| PageServiceRequest {
        project_id: "p".into(),
        page: page.into(),
        version: 1,
        service: service.into(),
        method: "echo".into(),
        params: json!({"hola": 1}),
    };
    let answered = page_service(&orch, &call(page_uri), &viewer).await.unwrap();
    assert_eq!(answered["ok"], true, "{answered}");
    assert_eq!(answered["value"]["params"], json!({"hola": 1}));
    assert_eq!(answered["value"]["generation"], 1);
    assert_eq!(
        host.frames_of("call")[0]["caller"]["actingFor"],
        "cairn://p/prj/roadmap"
    );

    // Another thread's page may name it, but the service answers its own
    // thread only; and only its own thread writes it.
    let foreign = "cairn://p/prj/devops/pages/peek";
    write(
        &orch,
        foreign,
        ChangeMode::Create,
        json!({"title": "Peek", "files": index_js(), "manifest": {"services": [service]}}),
    )
    .await
    .unwrap();
    let refused = page_service(&orch, &call(foreign), &viewer).await.unwrap();
    assert_eq!(refused["error"]["code"], "not_owner", "{refused}");
    write_as(
        &orch,
        "devops-run",
        service,
        json!({"files": {"main.ts": "serve({})"}}),
    )
    .await
    .unwrap_err();

    write(
        &orch,
        service,
        ChangeMode::Patch,
        json!({"files": {"main.ts": "serve({methods: {echo: (p) => ({p})}})"}}),
    )
    .await
    .unwrap();
    let answered = page_service(&orch, &call(page_uri), &viewer).await.unwrap();
    assert_eq!(answered["value"]["generation"], 2, "{answered}");
}

// ---- Badges ----

fn badged(badge: Value) -> Value {
    json!({"title": "Asks", "entry": "index.js", "files": {"index.js": ""}, "badge": badge})
}

#[test]
fn a_badge_counts_one_own_thread_table_under_the_sdk_row_filter() {
    for good in [
        json!({"table": "cairn:~/db/asks"}),
        json!({"table": "cairn:~/db/asks", "where": {}, "tone": "attention"}),
        json!({"table": "cairn:~/db/asks", "where": {"status": "open", "owner": null, "n": 2, "done": false, "closed_at": {"not": null}}, "tone": "neutral"}),
    ] {
        validate(&badged(good.clone())).unwrap_or_else(|why| panic!("{good}: {why}"));
    }
    for (bad, names) in [
        (
            json!({"table": "cairn://p/prj/roadmap/db/asks"}),
            "cairn:~/db/<table>",
        ),
        (json!({"table": "cairn://db/issues"}), "cairn:~/db/<table>"),
        (json!({"table": "cairn:~/db/asks/1"}), "not one row"),
        (json!({"table": "cairn:~/db/asks?where=a=1"}), "query"),
        (json!({"table": "cairn:~/db"}), "cairn:~/db/<table>"),
        (json!({"table": "cairn:~/db/schema"}), "schema listing"),
        (json!({"table": "cairn:~/db/*"}), "wildcard"),
        (json!({"table": "cairn:~/db/a%2Fb"}), "URI segment"),
        (json!({"table": "cairn:~/db/asks#x"}), "query"),
        (json!({"where": {"status": "open"}}), "names no table"),
        (
            json!({"table": "cairn:~/db/asks", "sql": "SELECT 1"}),
            "`sql` is not a badge key",
        ),
        (
            json!({"table": "cairn:~/db/asks", "tone": "red"}),
            "neither neutral nor attention",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": "status=open"}),
            "not an object",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"status": "null"}}),
            "reads as SQL NULL",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"status": ["a"]}}),
            "{not: value}",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"status": {"not": "a", "x": 1}}}),
            "{not: value}",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"status": {"not": {"not": 1}}}}),
            "{not: value}",
        ),
        (
            json!({"table": "cairn:~/db/asks", "where": {"a=b": 1}}),
            "cannot be named",
        ),
        (json!("cairn:~/db/asks"), "not an object"),
    ] {
        let why = validate(&badged(bad.clone())).unwrap_err();
        assert!(why.contains(names), "{bad}: {why}");
        assert!(
            why.contains("cairn:~/db/<table>"),
            "every refusal names the accepted shape: {why}"
        );
    }
}

/// The terms a badge counts under are exactly the decoded `where=` values the
/// SDK's `whereTerms` sends for the same `RowFilter` (packages/sdk/src/db.ts).
#[test]
fn badge_terms_match_the_sdks_where_terms() {
    for (filter, terms) in [
        (json!({"status": "open"}), vec!["status=open"]),
        (json!({"done": true}), vec!["done=1"]),
        (json!({"done": false}), vec!["done=0"]),
        (json!({"n": 2}), vec!["n=2"]),
        (json!({"n": 2.0}), vec!["n=2"]),
        (json!({"n": -2.5}), vec!["n=-2.5"]),
        (json!({"owner": null}), vec!["owner=null"]),
        (json!({"owner": {"not": null}}), vec!["owner!=null"]),
        (json!({"status": {"not": "closed"}}), vec!["status!=closed"]),
        (json!({"note": "a b&c=d?%/#"}), vec!["note=a b&c=d?%/#"]),
        (json!({"note": "Null"}), vec!["note=Null"]),
        (json!({"a": 1, "b": "x"}), vec!["a=1", "b=x"]),
    ] {
        let badge = page_badge(&badged(
            json!({"table": "cairn:~/db/asks", "where": filter}),
        ))
        .unwrap()
        .unwrap();
        assert_eq!(badge.table, "asks");
        let mut got = badge.terms.clone();
        got.sort();
        assert_eq!(got, terms, "{filter}");
    }
}

#[test]
fn a_patch_keeps_an_omitted_badge_and_null_clears_it() {
    let badge = json!({"table": "cairn:~/db/asks"});
    let created = compose(None, &badged(badge.clone()), false, "index.js").unwrap();
    let retitled = compose(Some(&created), &json!({"title": "New"}), true, "index.js").unwrap();
    assert_eq!(retitled["badge"], badge);
    let cleared = compose(Some(&retitled), &json!({"badge": null}), true, "index.js").unwrap();
    assert!(cleared.get("badge").is_none());
    validate(&cleared).unwrap();
    let created_without = compose(None, &badged(Value::Null), false, "index.js").unwrap();
    assert!(created_without.get("badge").is_none());
    validate(&created_without).unwrap();
}

const ASKS_PAGE: &str = "cairn://p/prj/roadmap/pages/asks";

async fn seed_asks(orch: &Orchestrator, open: usize, closed: usize) {
    let mut values: Vec<String> = Vec::new();
    values.extend(
        (0..open).map(|i| format!("('open', {})", if i % 2 == 0 { "NULL" } else { "'ann'" })),
    );
    values.extend((0..closed).map(|_| "('closed', 'bo')".to_string()));
    let mut sql =
        "CREATE TABLE IF NOT EXISTS asks(id INTEGER PRIMARY KEY, status TEXT, owner TEXT);"
            .to_string();
    if !values.is_empty() {
        sql.push_str(&format!(
            "INSERT INTO asks(status, owner) VALUES {};",
            values.join(", ")
        ));
    }
    write(
        orch,
        "cairn://p/prj/roadmap/db",
        ChangeMode::Patch,
        json!({ "sql": sql }),
    )
    .await
    .unwrap();
}

async fn badge_of(orch: &Orchestrator, version: i32) -> Option<PageBadgeState> {
    page_badge_state(
        orch,
        &PageBadgeRequest {
            project_id: "p".into(),
            page: ASKS_PAGE.into(),
            version,
        },
        &json!({"kind": "anonymous"}),
    )
    .await
    .unwrap()
}

async fn diag_rows(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT detail FROM page_calls WHERE page_uri = ?1 AND verb = 'diag' ORDER BY created_at, rowid",
            cairn_db::turso::params![ASKS_PAGE],
            |row| row.text(0),
        )
        .await
        .unwrap()
}

/// The count covers every matching row, past the 200-row window a page's own
/// read delivers, under exactly the row grammar's filter semantics.
#[tokio::test]
async fn a_badge_counts_every_matching_row_of_its_own_threads_table() {
    let (orch, _) = seeded().await;
    seed_asks(&orch, 250, 3).await;
    let mut version = 0;
    for (filter, expected) in [
        (json!({"status": "open"}), 250),
        (json!({}), 253),
        (json!({"status": "open", "owner": null}), 125),
        (json!({"owner": {"not": null}}), 128),
        // `!=` keeps rows whose column is null, unlike SQL's bare `!=`.
        (json!({"owner": {"not": "ann"}}), 128),
        (json!({"status": "none"}), 0),
    ] {
        let mode = if version == 0 {
            ChangeMode::Create
        } else {
            ChangeMode::Patch
        };
        write(
            &orch,
            ASKS_PAGE,
            mode,
            json!({"title": "Open asks", "files": index_js(), "badge": {"table": "cairn:~/db/asks", "where": filter, "tone": "attention"}}),
        )
        .await
        .unwrap();
        version += 1;
        let state = badge_of(&orch, version).await.expect("a declared badge");
        assert_eq!(state.count, Some(expected), "{filter}");
        assert_eq!(state.error, None);
        assert_eq!(state.tone, "attention");
        assert_eq!(
            state.scope,
            json!({"store": "thread", "thread": "roadmap", "tables": ["asks"]})
        );
        assert_eq!(state.shown(), (expected > 0).then_some(expected));
    }
    assert!(
        diag_rows(&orch).await.is_empty(),
        "a successful count logs nothing"
    );

    write(&orch, ASKS_PAGE, ChangeMode::Patch, json!({"badge": null}))
        .await
        .unwrap();
    assert_eq!(badge_of(&orch, version + 1).await, None);
}

/// A count that cannot be taken hides the badge, is never a zero, keeps its
/// scope so the next write recovers it, and is logged once per version and
/// reason rather than once per recount.
#[tokio::test]
async fn a_badge_that_cannot_be_counted_hides_logs_once_and_recovers() {
    let (orch, _) = seeded().await;
    write(
        &orch,
        ASKS_PAGE,
        ChangeMode::Create,
        json!({"title": "Open asks", "files": index_js(), "badge": {"table": "cairn:~/db/asks", "where": {"status": "open"}}}),
    )
    .await
    .unwrap();
    for _ in 0..3 {
        let state = badge_of(&orch, 1).await.unwrap();
        assert_eq!(state.count, None);
        assert_eq!(state.shown(), None);
        assert!(state.error.is_some());
        assert_eq!(state.tone, "neutral");
        assert_eq!(state.scope["tables"], json!(["asks"]));
    }
    let logged = diag_rows(&orch).await;
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(logged[0].starts_with("badge: "), "{logged:?}");
    assert!(logged[0].contains("No table `asks`"), "{logged:?}");

    seed_asks(&orch, 2, 1).await;
    let recovered = badge_of(&orch, 1).await.unwrap();
    assert_eq!((recovered.count, recovered.error), (Some(2), None));

    // A column the table lacks is a failure too, never a zero.
    write(
        &orch,
        ASKS_PAGE,
        ChangeMode::Patch,
        json!({"badge": {"table": "cairn:~/db/asks", "where": {"state": "open"}}}),
    )
    .await
    .unwrap();
    let unknown = badge_of(&orch, 2).await.unwrap();
    assert_eq!(unknown.count, None);
    assert!(
        unknown.error.as_deref().unwrap().contains("state"),
        "{unknown:?}"
    );
}

#[tokio::test]
async fn a_draft_declares_no_badge() {
    let (orch, _) = seeded().await;
    let refused = write(
        &orch,
        "cairn://p/prj/7/1/builder/pages/sketch",
        ChangeMode::Create,
        json!({"title": "Sketch", "files": index_js(), "badge": {"table": "cairn:~/db/asks"}}),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("its thread adopts it first"), "{refused}");
}

/// Both listings show the count beside the title, and name a failure rather
/// than showing it as zero. A reader whose grants cannot be represented sees
/// no count at all.
#[tokio::test]
async fn the_page_listings_show_the_same_badge_counts() {
    let (orch, _) = seeded().await;
    seed_asks(&orch, 2, 1).await;
    for (page, filter, promoted) in [
        (ASKS_PAGE, json!({"status": "open"}), true),
        (
            "cairn://p/prj/roadmap/pages/done",
            json!({"status": "none"}),
            true,
        ),
    ] {
        write(
            &orch,
            page,
            ChangeMode::Create,
            json!({"title": "Open asks", "files": index_js(), "promoted": promoted,
                   "badge": {"table": "cairn:~/db/asks", "where": filter}}),
        )
        .await
        .unwrap();
    }
    write(
        &orch,
        "cairn://p/prj/roadmap/pages/broken",
        ChangeMode::Create,
        json!({"title": "Broken", "files": index_js(), "promoted": true,
               "badge": {"table": "cairn:~/db/gone"}}),
    )
    .await
    .unwrap();

    let thread = read_as_agent(&orch, "cairn://p/prj/roadmap/pages").await;
    assert!(
        thread.contains("[asks](cairn://p/prj/roadmap/pages/asks) · Open asks [2] ·"),
        "{thread}"
    );
    assert!(
        thread.contains("[done](cairn://p/prj/roadmap/pages/done) · Open asks ·"),
        "{thread}"
    );
    assert!(thread.contains("badge hidden: No table `gone`"), "{thread}");

    let project = read_as_agent(&orch, "cairn://p/prj/pages").await;
    assert!(
        project.contains("[Open asks](cairn://p/prj/roadmap/pages/asks) [2] ·"),
        "{project}"
    );
    assert!(
        project.contains("[Open asks](cairn://p/prj/roadmap/pages/done) · done"),
        "{project}"
    );
    assert!(
        project.contains("badge hidden: No table `gone`"),
        "{project}"
    );

    let json_index = read_as_agent(&orch, "cairn://p/prj/pages?format=json").await;
    let listed: Value = serde_json::Deserializer::from_str(&json_index)
        .into_iter::<Value>()
        .next()
        .unwrap()
        .unwrap();
    let asks = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|page| page["name"] == "asks")
        .unwrap();
    assert_eq!(
        asks["badge"],
        json!({"table": "cairn:~/db/asks", "where": {"status": "open"}, "tone": "neutral"})
    );
    assert_eq!(asks["badgeState"]["count"], 2);

    // The page's own source stays exactly what was stored.
    let source = read(&orch, &format!("{ASKS_PAGE}?format=json")).await;
    assert!(!source.contains("count"), "{source}");

    let stranger = crate::resources::read_cairn_resource(
        &orch,
        &McpCallbackRequest {
            run_id: Some("no-such-run".into()),
            ..request()
        },
        "cairn://p/prj/roadmap/pages",
    )
    .await;
    assert!(!stranger.contains("[2]"), "{stranger}");
    assert!(
        stranger.contains("does not resolve to an agent"),
        "{stranger}"
    );
}

/// The page's own read names its badge in the host-owned footer, whether or
/// not the page's render succeeds.
#[tokio::test]
async fn a_page_read_names_its_badge_beside_its_title() {
    if !renders_here("a_page_read_names_its_badge_beside_its_title") {
        return;
    }
    let (orch, _) = seeded().await;
    seed_asks(&orch, 2, 1).await;
    write(
        &orch,
        ASKS_PAGE,
        ChangeMode::Create,
        json!({"title": "Open asks", "files": index_js(),
               "badge": {"table": "cairn:~/db/asks", "where": {"status": "open"}, "tone": "attention"}}),
    )
    .await
    .unwrap();
    let body = read_as_agent(&orch, ASKS_PAGE).await;
    assert!(
        body.contains("Badge: Open asks [2] · 2 matching row(s) of `asks` · attention"),
        "{body}"
    );
}
