use crate::common;
use cairn_core_base::storage::{LocalDb, RowExt};
use serde_json::json;

const PROJECT: &str = "hom";
const PLACEHOLDER: &str = "thread-7";
const RUN: &str = "r-1";

async fn fixture() -> (
    tempfile::TempDir,
    std::sync::Arc<LocalDb>,
    cairn_core::internal::orchestrator::Orchestrator,
    String,
) {
    let run = format!("fixture-{}", uuid::Uuid::new_v4());
    let (temp, db, orch, _repo) = common::project_resource_fixture(PROJECT).await;
    common::seed_authenticated_thread_run(&db, &format!("project-{PROJECT}"), PLACEHOLDER, &run)
        .await;
    cairn_core_base::threads::store::use_test_path(
        &format!("thread-{run}"),
        temp.path().join("thread-store.db"),
    );
    (temp, db, orch, run)
}

#[tokio::test]
async fn authenticated_resource_only_thread_creation_completes() {
    let (_temp, db, orch, _repo) = common::project_resource_fixture(PROJECT).await;
    common::seed_authenticated_thread_run(&db, &format!("project-{PROJECT}"), PLACEHOLDER, RUN)
        .await;

    let result = crate::callback_fixtures::change_resource_as_run(
        &orch,
        json!([{
            "target": format!("cairn://p/{PROJECT}/threads"),
            "mode": "append",
            "payload": { "name": "created-from-write", "jurisdiction": "Writes from the CLI" }
        }]),
        Some(RUN),
    )
    .await;

    assert!(
        result.contains("is with the operator"),
        "the resource write must reach the thread request instead of overflowing: {result}"
    );
}

async fn thread_name(db: &LocalDb) -> String {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query("SELECT name FROM threads LIMIT 1", ()).await?;
            rows.next().await?.expect("the thread row survives").text(0)
        })
    })
    .await
    .unwrap()
}

async fn written_intent(run: &str) -> Option<String> {
    let thread_id = format!("thread-{run}");
    let store = cairn_core_base::threads::store::open(&thread_id)
        .await
        .unwrap();
    store
        .query_opt_text(
            "SELECT current_intent FROM intent WHERE id = 1 AND updated_at IS NOT NULL",
            (),
        )
        .await
        .unwrap()
}

fn rename_to(name: &str) -> serde_json::Value {
    json!({ "target": "cairn:~", "mode": "patch", "payload": { "name": name } })
}

fn patch_intent(intent: &str) -> serde_json::Value {
    json!({
        "target": "cairn:~/db/intent/1",
        "mode": "patch",
        "payload": { "current_intent": intent }
    })
}

#[tokio::test]
async fn a_thread_renames_itself_and_writes_its_intent_in_one_batch() {
    let (_temp, db, orch, run) = fixture().await;

    crate::callback_fixtures::change_resource_as_run(
        &orch,
        json!([
            rename_to("execution"),
            patch_intent("Placing work on machines.")
        ]),
        Some(&run),
    )
    .await;

    assert_eq!(thread_name(&db).await, "execution");
    assert_eq!(
        written_intent(&run).await.as_deref(),
        Some("Placing work on machines.")
    );
}

#[tokio::test]
async fn an_item_that_resolves_through_a_failed_rename_names_the_rename() {
    let (_temp, db, orch, run) = fixture().await;

    crate::callback_fixtures::change_resource_as_run(
        &orch,
        json!([rename_to("Execution_Thread"), patch_intent("Placing work.")]),
        Some(&run),
    )
    .await;

    assert_eq!(
        thread_name(&db).await,
        PLACEHOLDER,
        "a refused rename leaves the thread where it was"
    );
    assert_eq!(
        written_intent(&run).await,
        None,
        "the dependent item wrote nothing"
    );
}

#[tokio::test]
async fn blocking_envelope_keeps_successes_and_failures_in_the_same_report() {
    let (_temp, _db, orch, run) = fixture().await;
    let result = crate::callback_fixtures::change_resource_as_run(
        &orch,
        json!([
            {
                "target": "cairn://p/missing/messages",
                "mode": "append",
                "payload": { "content": "must fail" }
            },
            {
                "target": format!("cairn://p/{PROJECT}/messages"),
                "mode": "append",
                "payload": { "content": "must persist" }
            },
            {
                "target": "cairn:~/tasks",
                "mode": "append",
                "payload": {
                    "subagentType": "Explore",
                    "description": "missing fixture agent",
                    "prompt": "Do not spawn"
                }
            }
        ]),
        Some(&run),
    )
    .await;
    let report: serde_json::Value = serde_json::from_str(&result).unwrap();
    assert_eq!(report["applied"].as_array().unwrap().len(), 1, "{result}");
    assert_eq!(report["applied"][0]["index"], 1);
    assert_eq!(report["failures"].as_array().unwrap().len(), 2, "{result}");
    assert_eq!(report["failures"][0]["index"], 0);
    assert_eq!(report["failures"][1]["index"], 2);
    assert!(report["failures"][1]["error"]
        .as_str()
        .unwrap()
        .contains("Agent config not found: Explore"));
    assert_eq!(report["partial_success"], true);
    assert!(report.get("blocking").is_none(), "{result}");
}
