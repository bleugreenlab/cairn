use cairn_common::protocol::DispatchOrigin;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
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
                {"slug": "core", "title": "Core", "owner": "cairn://p/prj/roadmap", "issues": ["cairn://p/prj/7"]},
                {"slug": "boot", "title": "Boot", "owner": "cairn://p/prj/devops", "after": ["core"]},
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
    assert_eq!(entity["leadUri"], "cairn://p/prj/roadmap");
    assert_eq!(entity["idleAfterSeconds"], 86_400);
    assert_eq!(
        entity["progress"],
        json!({"done": 0, "total": 2, "inProgress": 1, "ready": 0, "blocked": 1, "dropped": 0})
    );
    assert_eq!(entity["slices"][0]["state"], "in_progress");
    assert_eq!(entity["slices"][0]["issues"][0]["status"], "active");
    assert_eq!(entity["slices"][1]["ownerUri"], "cairn://p/prj/devops");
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
        json!({"slug": "archive", "title": "Archive", "goal": "Old work moves out", "lead": "cairn://p/prj/devops"}),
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
    assert_eq!(slugs("owner=cairn://p/prj/devops&").await, ["pairing"]);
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
        {"slug": "docs", "title": "Docs", "owner": "cairn://p/prj/roadmap", "after": ["boot"]},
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
