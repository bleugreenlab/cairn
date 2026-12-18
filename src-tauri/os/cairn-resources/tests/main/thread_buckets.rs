use std::collections::HashMap;
use std::sync::Arc;

use cairn_core::buckets::BucketBlobStore;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::issues::status::{update_status, ResolutionActor};
use cairn_core::models::{
    AgentSnapshot, ExecutionSnapshot, Fence, RecipeSnapshot, RecipeTrigger, TriggerContext,
    TriggerType,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use serde_json::{json, Value};
use sha2::Digest;

use crate::callback_fixtures::{change_resource_as_run, read_resource, read_resource_as_run};
use crate::common;

const PROJECT: &str = "bkt";
const OWNER: &str = "bucket-owner";
const STRANGER: &str = "bucket-stranger";
const CHILD: &str = "run-child";

const SEED: &str = "
    INSERT INTO buckets(id, project_id, thread_id, name, max_bytes, retention_policy_json, sensitivity,
        created_by_principal_json, created_by_appearance_json, approved_request_id, created_at)
      VALUES ('b-data', 'project-bkt', 'thread-bucket-owner', 'data', 1000000,
              '{\"supersededBlobRetentionDays\":1}', 'internal', '{}', '{}', 'request', 1),
             ('b-mirror', 'project-bkt', 'thread-bucket-owner', 'mirror', 1000000,
              '{\"supersededBlobRetentionDays\":1}', 'internal', '{}', '{}', 'request', 1);
    INSERT INTO issues(id, project_id, number, title, status, attention, parent_thread_id, created_at, updated_at)
      VALUES ('i-1', 'project-bkt', 1, 'Child', 'active', 'none', 'thread-bucket-owner', 1, 1);
    INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
      VALUES ('exec-1', 'build', 'i-1', 'project-bkt', 'running', 1, 1);
    INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
      VALUES ('job-child', 'exec-1', 'i-1', 'project-bkt', 'builder', 'running', 'builder', 1, 1);
    INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
      VALUES ('run-child', 'i-1', 'project-bkt', 'job-child', 'live', 1, 1);
    INSERT INTO executions(id, recipe_id, project_id, status, started_at, seq)
      SELECT 'exec-' || id, 'thread', project_id, 'running', 1, 2 FROM jobs WHERE execution_id IS NULL;
    UPDATE jobs SET agent_config_id = 'agent-1', execution_id = COALESCE(execution_id, 'exec-' || id);
    UPDATE jobs SET agent_config_id = 'agent-deny' WHERE id = 'job-bucket-stranger';
";

fn snapshot() -> String {
    let agent = AgentSnapshot {
        edited_keys: Default::default(),
        id: "agent-1".to_string(),
        name: "Agent".to_string(),
        description: String::new(),
        prompt: String::new(),
        models: Vec::new(),
        selection: None,
        provider_account: None,
        model: None,
        skills: None,
        fence: None,
        sandbox: None,
        on_escape: None,
        resolved_backend: None,
        extras: None,
        seed_budget_tokens: None,
        seed_eras: None,
    };
    let deny = AgentSnapshot {
        id: "agent-deny".to_string(),
        fence: Some(Fence::Deny),
        ..agent.clone()
    };
    ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "recipe".to_string(),
            name: "Buckets".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        HashMap::from([
            ("agent-1".to_string(), agent),
            ("agent-deny".to_string(), deny),
        ]),
        HashMap::new(),
        TriggerContext {
            issue_id: None,
            project_id: "project-bkt".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap()
}

struct Fixture {
    _temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: Orchestrator,
}

async fn fixture() -> Fixture {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let project_id = common::insert_project_with_repo(&db, PROJECT, &repo).await;
    common::seed_authenticated_thread_run(&db, &project_id, "devops", OWNER).await;
    common::seed_authenticated_thread_run(&db, &project_id, "other", STRANGER).await;
    db.execute_script(SEED).await.unwrap();
    db.execute(
        "UPDATE executions SET snapshot = ?1",
        vec![cairn_db::turso::Value::Text(snapshot())],
    )
    .await
    .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let store = BucketBlobStore::local(&temp.path().join("home"));
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .bucket_store(Some(Arc::new(store)))
    .boot_at(0)
    .build();
    Fixture {
        _temp: temp,
        db,
        orch,
    }
}

fn bucket(path: &str) -> String {
    format!("cairn://p/{PROJECT}/devops/buckets/{path}")
}

async fn write(fixture: &Fixture, run: &str, target: &str, mode: &str, payload: Value) -> Value {
    let rendered = change_resource_as_run(
        &fixture.orch,
        json!([{ "target": target, "mode": mode, "payload": payload }]),
        Some(run),
    )
    .await;
    serde_json::from_str(&rendered)
        .unwrap_or_else(|error| panic!("{run} {mode} {target}: {error}: {rendered}"))
}

fn applied(report: &Value) -> &Value {
    let item = &report["applied"][0];
    assert!(item.is_object(), "not applied: {report}");
    item
}

fn refused(report: &Value) -> String {
    report["failures"][0]["error"]
        .as_str()
        .unwrap_or_else(|| panic!("not refused: {report}"))
        .to_string()
}

async fn bindings(fixture: &Fixture, path: &str) -> i64 {
    fixture
        .db
        .query_opt_i64(
            "SELECT count(*) FROM bucket_objects WHERE path = ?1 AND kind = 'binding'",
            vec![cairn_db::turso::Value::Text(path.to_string())],
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_thread_hands_its_child_issue_exactly_what_it_attached() {
    let fixture = fixture().await;
    let train = bucket("data/train.jsonl");

    let wrote = applied(
        &write(
            &fixture,
            OWNER,
            &train,
            "create",
            json!({ "content": "row-1\n" }),
        )
        .await,
    )["summary"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        wrote.starts_with(&format!("Wrote {train}: 6 bytes")),
        "{wrote}"
    );
    let owned = read_resource_as_run(&fixture.orch, &train, Some(OWNER)).await;
    assert!(owned.starts_with("row-1\n"), "{owned}");
    let listing = read_resource_as_run(&fixture.orch, bucket("data"), Some(OWNER)).await;
    assert!(listing.contains("`train.jsonl`"), "{listing}");

    let before = read_resource_as_run(&fixture.orch, &train, Some(CHILD)).await;
    assert!(!before.contains("row-1"), "{before}");
    assert!(before.contains("attach it to your issue"), "{before}");

    applied(
        &write(
            &fixture,
            OWNER,
            &format!("cairn://p/{PROJECT}/1"),
            "patch",
            json!({ "buckets": [
                { "uri": bucket("data"), "mode": "ro" },
                { "uri": bucket("mirror/runs"), "mode": "append" },
            ] }),
        )
        .await,
    );
    let issue = read_resource(&fixture.orch, format!("cairn://p/{PROJECT}/1")).await;
    let section = &issue[issue
        .find("## Attached buckets")
        .unwrap_or_else(|| panic!("no attached buckets: {issue}"))..];
    assert!(
        section.contains(&format!("`{}`: ro", bucket("data"))),
        "{section}"
    );
    assert!(
        section.contains(&format!("`{}`: append", bucket("mirror/runs"))),
        "{section}"
    );

    let attached = read_resource_as_run(&fixture.orch, &train, Some(CHILD)).await;
    assert!(attached.starts_with("row-1\n"), "{attached}");
    let result = bucket("mirror/runs/r1.json");
    applied(
        &write(
            &fixture,
            CHILD,
            &result,
            "create",
            json!({ "content": "{}" }),
        )
        .await,
    );
    let runs = read_resource_as_run(&fixture.orch, bucket("mirror/runs"), Some(OWNER)).await;
    assert!(
        runs.contains(&format!("cairn://p/{PROJECT}/1")),
        "bound by the child's issue: {runs}"
    );
    let unread = read_resource_as_run(&fixture.orch, bucket("mirror/runs"), Some(CHILD)).await;
    assert!(unread.contains("attach it to your issue"), "{unread}");
    let beside = read_resource_as_run(&fixture.orch, bucket("mirror"), Some(CHILD)).await;
    assert!(beside.contains("attach it to your issue"), "{beside}");

    let bytes = b"0123456789";
    let lease = write(
        &fixture,
        CHILD,
        &bucket("mirror/runs/big.bin"),
        "create",
        json!({ "upload": {
            "sha256": format!("{:x}", sha2::Sha256::digest(bytes)),
            "size": bytes.len(),
        } }),
    )
    .await;
    let descriptor = &applied(&lease)["data"];
    assert_eq!(descriptor["transfer"]["kind"], "local", "{lease}");
    assert_eq!(descriptor["transfer"]["method"], "PUT", "{lease}");
    let upload_id = descriptor["uploadId"].as_str().unwrap().to_string();
    let token = descriptor["transfer"]["headers"]["authorization"]
        .as_str()
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_else(|| panic!("no bearer ticket: {lease}"))
        .to_string();
    let service = fixture.orch.buckets().unwrap();
    assert!(service.redeem_ticket(&token, &upload_id, "PUT").is_some());
    assert!(service.redeem_ticket(&token, &upload_id, "PUT").is_none());
    let commit = refused(
        &write(
            &fixture,
            CHILD,
            &bucket("mirror/runs/big.bin"),
            "patch",
            json!({ "commit": upload_id }),
        )
        .await,
    );
    assert!(!commit.is_empty());
    assert_eq!(bindings(&fixture, "runs/big.bin").await, 0);

    let stranger = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        change_resource_as_run(
            &fixture.orch,
            json!([{ "target": bucket("data/x"), "mode": "create", "payload": { "content": "x" } }]),
            Some(STRANGER),
        ),
    )
    .await
    .expect("a stranger's write answers rather than waiting");
    assert!(!stranger.contains("Wrote "), "{stranger}");
    assert_eq!(bindings(&fixture, "x").await, 0);

    update_status(&fixture.orch, "i-1", "closed", ResolutionActor::User)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    let after = read_resource_as_run(&fixture.orch, &train, Some(CHILD)).await;
    assert!(!after.contains("row-1"), "{after}");
}
