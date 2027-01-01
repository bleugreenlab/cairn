use cairn_common::contract::ChangeItem;
use cairn_common::protocol::DispatchOrigin;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use serde_json::{json, Value};

use super::pages::seeded;

async fn write(
    orch: &Orchestrator,
    run: Option<&str>,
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
        cwd: "/tmp".to_string(),
        run_id: run.map(str::to_string),
        origin: run.is_none().then_some(DispatchOrigin::DesktopOperator),
        tool: "write".to_string(),
        ..Default::default()
    };
    cairn_resources::testing::mutations::dispatch_resource_change(orch, &request, 0, &item, false)
        .await
        .map(|change| change.summary)
        .map_err(|failure| failure.error)
}

async fn read(orch: &Orchestrator, uri: &str) -> String {
    cairn_mcp::handlers::read::batch::testing::read_batch_envelope(orch, json!([uri]))
        .await
        .text
}

async fn read_json(orch: &Orchestrator, uri: &str) -> Value {
    let text = read(orch, uri).await;
    text.lines()
        .find_map(|line| {
            serde_json::from_str::<Value>(line)
                .ok()
                .filter(Value::is_object)
        })
        .unwrap_or_else(|| panic!("no JSON in {text}"))
}

const COLLECTION: &str = "cairn://p/prj/roadmaps";
const ENTITY: &str = "cairn://p/prj/roadmaps/pairing";

async fn create(orch: &Orchestrator) -> String {
    write(
        orch,
        Some("roadmap-run"),
        COLLECTION,
        ChangeMode::Append,
        json!({
            "slug": "pairing", "title": "Device pairing", "goal": "A machine joins by itself",
            "slices": [
                {"slug": "core", "title": "Core", "owner": "cairn://p/prj/t/roadmap", "issues": ["cairn://p/prj/7"]},
                {"slug": "boot", "title": "Boot", "owner": "cairn://p/prj/t/devops", "after": ["core"]},
            ]
        }),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_creates_a_roadmap_and_reads_it_in_every_form() {
    let (orch, _) = seeded().await;
    let summary = create(&orch).await;
    assert!(
        summary.contains(&format!(
            "Created {ENTITY}, led by roadmap: active (0/2 done"
        )),
        "{summary}"
    );

    let page = read(&orch, ENTITY).await;
    for part in [
        "# Device pairing",
        "A machine joins by itself",
        "### Core (`core`) · in progress",
        "[Draft work](cairn://p/prj/7) · active",
        "### Boot (`boot`) · blocked",
        "Waits on: `core` (in progress)",
    ] {
        assert!(page.contains(part), "{part} in {page}");
    }

    let entity = read_json(&orch, &format!("{ENTITY}?format=json")).await;
    assert_eq!(entity["uri"], ENTITY);
    assert_eq!(entity["lead"], "roadmap");
    assert_eq!(entity["leadUri"], "cairn://p/prj/t/roadmap");
    assert_eq!(entity["idleAfterSeconds"], 86_400);
    assert_eq!(
        entity["progress"],
        json!({"done": 0, "total": 2, "inProgress": 1, "ready": 0, "blocked": 1, "dropped": 0})
    );
    assert_eq!(entity["slices"][0]["state"], "in_progress");
    assert_eq!(entity["slices"][0]["issues"][0]["status"], "active");
    assert_eq!(entity["slices"][1]["ownerUri"], "cairn://p/prj/t/devops");
    assert_eq!(entity["slices"][1]["after"], json!(["core"]));

    let list = read_json(&orch, &format!("{COLLECTION}?format=json")).await;
    assert_eq!(list["after"], Value::Null);
    assert_eq!(list["roadmaps"][0]["uri"], ENTITY);
    assert_eq!(list["roadmaps"][0]["progress"], entity["progress"]);

    let status = read(&orch, &format!("{ENTITY}?status")).await;
    assert!(
        status
            .contains("Device pairing · active · 0/2 done, 1 in progress, 1 blocked, last edited "),
        "{status}"
    );
    let missing = read(&orch, "cairn://p/prj/roadmaps/none?status").await;
    assert!(missing.contains("No record at this address"), "{missing}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_collection_filters_by_status_owner_and_lead_and_pages_by_slug() {
    let (orch, _) = seeded().await;
    create(&orch).await;
    write(
        &orch,
        None,
        COLLECTION,
        ChangeMode::Append,
        json!({"slug": "archive", "title": "Archive", "goal": "Old work moves out", "lead": "cairn://p/prj/t/devops"}),
    )
    .await
    .unwrap();
    let slugs = |query: &'static str| {
        let orch = &orch;
        async move {
            read_json(orch, &format!("{COLLECTION}?{query}format=json")).await["roadmaps"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["slug"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(slugs("").await, ["archive", "pairing"]);
    assert_eq!(slugs("lead=devops&").await, ["archive"]);
    assert_eq!(slugs("owner=cairn://p/prj/t/devops&").await, ["pairing"]);
    assert_eq!(slugs("after=archive&").await, ["pairing"]);
    let first = read_json(&orch, &format!("{COLLECTION}?limit=1&format=json")).await;
    assert_eq!(first["after"], "archive");

    write(
        &orch,
        None,
        "cairn://p/prj/roadmaps/archive",
        ChangeMode::Patch,
        json!({"status": "closed"}),
    )
    .await
    .unwrap();
    assert_eq!(slugs("").await, ["pairing"]);
    assert_eq!(slugs("status=closed&").await, ["archive"]);
    assert_eq!(slugs("status=all&").await, ["archive", "pairing"]);
    let refused = read(&orch, &format!("{COLLECTION}?status=open")).await;
    assert!(refused.contains("is not active, paused"), "{refused}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_filter_is_a_thread_even_when_a_project_resource_has_that_name() {
    let (orch, _) = seeded().await;
    create(&orch).await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO threads(id, project_id, parent_thread_id, name, status, created_at, updated_at)
               SELECT 'metrics-thread', id, NULL, 'metrics', 'active', 1, 1 FROM projects WHERE key = 'prj';
             INSERT INTO threads(id, project_id, parent_thread_id, name, status, created_at, updated_at)
               SELECT 'kid-thread', id, 'metrics-thread', 'kid', 'active', 1, 1 FROM projects WHERE key = 'prj';
             UPDATE roadmaps SET lead_thread_id = 'metrics-thread';
             UPDATE roadmap_slices SET owner_thread_id = 'kid-thread' WHERE slug = 'boot';",
        )
        .await
        .unwrap();
    for (query, found) in [
        ("lead=metrics", 1),
        ("lead=cairn://p/prj/t/metrics", 1),
        ("owner=metrics/kid", 1),
        ("owner=cairn://p/prj/roadmap", 1),
        ("owner=metrics", 0),
    ] {
        let list = read_json(&orch, &format!("{COLLECTION}?{query}&format=json")).await;
        assert_eq!(list["roadmaps"].as_array().unwrap().len(), found, "{query}");
    }
    let refused = read(
        &orch,
        &format!("{COLLECTION}?lead=cairn://p/other/t/metrics"),
    )
    .await;
    assert!(
        refused.contains("is not a thread of this project"),
        "{refused}"
    );
}

async fn lead_notices(orch: &Orchestrator) -> Vec<String> {
    use cairn_core_base::storage::RowExt;
    orch.db
        .local
        .query_all(
            "SELECT content FROM messages WHERE content LIKE 'The operator %' ORDER BY rowid"
                .to_string(),
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_operator_changes_a_roadmaps_status_and_its_lead_is_told() {
    use cairn_resources::set_roadmap_status_as_operator as set;
    let (orch, _) = seeded().await;
    create(&orch).await;
    let status = || async {
        read_json(&orch, &format!("{ENTITY}?format=json")).await["status"]
            .as_str()
            .unwrap()
            .to_string()
    };

    set(&orch, ENTITY, "active", "paused", Some("  "))
        .await
        .unwrap();
    assert_eq!(status().await, "paused");
    set(&orch, ENTITY, "paused", "active", None).await.unwrap();
    assert_eq!(status().await, "active");
    set(&orch, ENTITY, "active", "closed", Some("Superseded"))
        .await
        .unwrap();
    assert_eq!(status().await, "closed");
    let stale = set(&orch, ENTITY, "active", "paused", None)
        .await
        .unwrap_err();
    assert!(stale.contains("is closed now"), "{stale}");
    let after = read_json(&orch, &format!("{ENTITY}?format=json")).await;
    assert_eq!(after["status"], "closed");
    assert!(after["endedAt"].is_i64(), "{after}");
    set(&orch, ENTITY, "closed", "active", None).await.unwrap();
    assert_eq!(status().await, "active");
    assert_eq!(
        lead_notices(&orch).await,
        [
            format!("The operator paused the roadmap you lead: Device pairing ({ENTITY})."),
            format!(
                "The operator closed the roadmap you lead: Device pairing ({ENTITY}). Reason: Superseded"
            ),
        ]
    );

    for (uri, status, refusal) in [
        (COLLECTION, "paused", "is not a roadmap address"),
        ("cairn://p/prj/7", "paused", "is not a roadmap address"),
        ("cairn://p/prj/roadmaps/none", "paused", "does not exist"),
        (ENTITY, "done", "when its last slice lands"),
        (ENTITY, "open", "unknown roadmap status"),
    ] {
        let error = set(&orch, uri, "active", status, None).await.unwrap_err();
        assert!(error.contains(refusal), "{uri} {status}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_operator_cannot_reopen_a_roadmap_whose_slices_have_all_landed() {
    let (orch, _) = seeded().await;
    create(&orch).await;
    write(
        &orch,
        Some("roadmap-run"),
        ENTITY,
        ChangeMode::Patch,
        json!({"slices": [{"slug": "boot", "dropped": true, "reason": "cut"}]}),
    )
    .await
    .unwrap();
    orch.db
        .local
        .execute("UPDATE issues SET status = 'merged' WHERE number = 7", ())
        .await
        .unwrap();
    use cairn_resources::set_roadmap_status_as_operator as set;
    for swept in [false, true] {
        if swept {
            cairn_core::roadmaps::sweep(&orch).await;
        }
        let stale = set(&orch, ENTITY, "active", "paused", None)
            .await
            .unwrap_err();
        assert!(stale.contains("is done now"), "swept: {swept}: {stale}");
    }
    let error = set(&orch, ENTITY, "done", "active", None)
        .await
        .unwrap_err();
    assert!(error.contains("has landed"), "{error}");
    assert!(lead_notices(&orch).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_ready_slice_whose_owner_was_reminded_counts_as_stalled() {
    let (orch, _) = seeded().await;
    create(&orch).await;
    let stalled = || async {
        let list = read_json(&orch, &format!("{COLLECTION}?format=json")).await;
        list["roadmaps"][0]["stalled"].as_i64().unwrap()
    };
    let db = &orch.db.local;
    db.execute(
        "UPDATE roadmap_slices SET owner_stalled_at = 5 WHERE slug = 'core'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(stalled().await, 0, "an in-progress slice is not stalled");
    db.execute("UPDATE issues SET status = 'backlog' WHERE number = 7", ())
        .await
        .unwrap();
    assert_eq!(stalled().await, 1);
    db.execute(
        "UPDATE roadmap_slices SET owner_stalled_at = NULL, ready_notified_at = 5",
        (),
    )
    .await
    .unwrap();
    assert_eq!(stalled().await, 0, "the first notice is not a stall");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_patch_changes_slices_and_a_written_state_is_refused() {
    let (orch, _) = seeded().await;
    create(&orch).await;
    let patch = |payload: Value| {
        write(
            &orch,
            Some("devops-run"),
            ENTITY,
            ChangeMode::Patch,
            payload,
        )
    };
    let refused = patch(json!({"slices": [{"slug": "core", "state": "done"}]}))
        .await
        .unwrap_err();
    assert!(refused.contains("is never written"), "{refused}");
    let refused = patch(json!({"slices": [{"slug": "core", "after": ["boot"]}]}))
        .await
        .unwrap_err();
    assert!(refused.contains("wait on each other"), "{refused}");
    let refused = patch(json!({"nope": 1})).await.unwrap_err();
    assert!(refused.contains("nope"), "{refused}");

    let summary = patch(json!({"title": "Pairing", "slices": [
        {"slug": "core", "detach": ["cairn://p/prj/7"], "dropped": true, "reason": "cut"},
        {"slug": "docs", "title": "Docs", "owner": "cairn://p/prj/t/roadmap", "after": ["boot"]},
    ]}))
    .await
    .unwrap();
    assert!(
        summary.contains("0/2 done, 1 ready, 1 blocked, 1 dropped"),
        "{summary}"
    );
    let page = read(&orch, ENTITY).await;
    assert!(page.contains("- Dropped: cut"), "{page}");
}
