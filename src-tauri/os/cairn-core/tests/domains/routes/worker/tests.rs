use cairn_core::routes::worker::testing::*;
use cairn_core::routes::worker::*;
use cairn_core::routes::{FactRegistry, Mint, Presence};
use cairn_core_base::storage::WakeWindow;
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

#[tokio::test]
async fn a_thread_is_never_woken_by_its_own_write() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    standing_triggers(
        &db,
        "watcher",
        r#"[{"fact":"file_changed","pathPrefix":"src/"}]"#,
    )
    .await;
    let own = agent_write(&orch, &db, "watcher", "src/a/x.rs").await;
    drain_fact_log(&orch).await;
    assert_eq!(
        db.query_opt_text(
            "SELECT wakes_json FROM fact_log WHERE identity = ?1",
            (format!("file-change:{own}"),),
        )
        .await
        .unwrap(),
        None
    );
}

#[tokio::test]
async fn a_file_changed_row_holds_pointers_and_registry_fields_only() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    let id = agent_write(&orch, &db, "writer", "src/a/x.rs").await;
    let stored = db
            .query_one(
                "SELECT fields_json, record_id, record_ref, actor_job_id FROM fact_log WHERE identity = ?1",
                (format!("file-change:{id}"),),
                |row| {
                    Ok((
                        cairn_core_base::storage::RowExt::text(row, 0)?,
                        cairn_core_base::storage::RowExt::text(row, 1)?,
                        cairn_core_base::storage::RowExt::text(row, 2)?,
                        cairn_core_base::storage::RowExt::text(row, 3)?,
                    ))
                },
            )
            .await
            .unwrap();
    let fields: BTreeMap<String, Value> = serde_json::from_str(&stored.0).unwrap();
    let registry = FactRegistry::default();
    let spec = registry.source("file_changed").unwrap();
    assert!(fields
        .keys()
        .all(|key| spec.fields.get(key.as_str()).is_some_and(|f| f.stored)));
    assert_eq!(
        fields.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![
            "additions",
            "deletions",
            "node",
            "path",
            "project",
            "status"
        ]
    );
    assert_eq!(stored.1, id, "record_id is the file_changes row");
    assert_eq!(
        stored.2,
        "cairn://p/cairn/42/1/builder/changed?glob=src/a/x.rs"
    );
    assert_eq!(stored.3, "writer");
    assert_eq!(
        db.query_opt_i64("SELECT 1 FROM file_changes WHERE id = ?1", (stored.1,))
            .await
            .unwrap(),
        Some(1),
        "the pointer reaches the canonical row"
    );
}

#[tokio::test]
async fn editing_a_standing_trigger_replaces_the_cached_clause() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    standing_triggers(
        &db,
        "watcher",
        r#"[{"fact":"file_changed","pathPrefix":"old/"}]"#,
    )
    .await;
    agent_write(&orch, &db, "writer", "old/x.rs").await;
    drain_fact_log(&orch).await;

    standing_triggers(
        &db,
        "watcher",
        r#"[{"fact":"file_changed","pathPrefix":"new/"}]"#,
    )
    .await;
    let moved = agent_write(&orch, &db, "writer", "new/x.rs").await;
    let replaced = agent_write(&orch, &db, "writer", "old/y.rs").await;
    drain_fact_log(&orch).await;

    let wakes = |file: String| {
        let db = db.clone();
        async move {
            db.query_opt_text(
                "SELECT wakes_json FROM fact_log WHERE identity = ?1",
                (format!("file-change:{file}"),),
            )
            .await
            .unwrap()
        }
    };
    assert!(
        wakes(moved)
            .await
            .is_some_and(|wakes| wakes.contains("coalesced")),
        "the edited clause is live"
    );
    assert_eq!(wakes(replaced).await, None, "the replaced clause is gone");
}

#[tokio::test]
async fn a_long_mention_reaches_its_issue_whole_and_is_stored_once() {
    let temp = tempfile::tempdir().unwrap();
    let shipped = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../packs/core/routes/github-mention.yaml"),
    )
    .expect("the core pack ships the mention route");
    let (orch, db) = orchestrator(temp.path(), &[("github-mention", &shipped)]).await;
    crate::common::unit_test_defaults(&orch);
    let text = format!("@cairn {}MARKER-PAST-2000", "a".repeat(2500));
    let comment = cairn_core::github::relay::CommentTrigger {
        comment_id: 88,
        repository: "o/r".into(),
        number: 1,
        kind: "issue",
        author: "someone".into(),
        url: "https://github.com/o/r/issues/1#issuecomment-88".into(),
        body: text.clone(),
    };
    let origin = cairn_core::routes::installation_machine_origin(&orch).unwrap();
    let id = cairn_core::routes::mint(
        &orch,
        Mint {
            fact: cairn_core::github::relay::comment_fact(&comment, "cairn", origin),
            record_ref: comment.url.clone(),
            record_id: Some("88".into()),
            project_id: Some("p"),
            presence: Presence::Away,
            actor_job_id: None,
        },
    )
    .await
    .unwrap()
    .unwrap();
    drain_fact_log(&orch).await;

    let stored: BTreeMap<String, Value> =
        serde_json::from_str(&row(&db, id).await.fields_json).unwrap();
    assert!(!stored.contains_key("body"), "the comment is stored once");
    assert_eq!(stored["text"], text);
    let description = db
        .query_opt_text(
            "SELECT description FROM issues WHERE id != 'i' ORDER BY created_at DESC LIMIT 1",
            (),
        )
        .await
        .unwrap()
        .expect("the bundled mention route created an issue");
    assert!(
        description.starts_with("Repository: o/r\n"),
        "{description}"
    );
    assert!(description.ends_with("MARKER-PAST-2000"), "{description}");
}

async fn other_project_thread(db: &cairn_core_base::storage::LocalDb) {
    db.execute_batch(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('q','w','Other','other','/tmp/other',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('tq','q','ui','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('other-watcher','tq','q','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('other-watcher-run','other-watcher','running',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('tq2','q','api','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('other-writer','tq2','q','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('other-writer-run','other-writer','running',1,1);",
        )
        .await
        .unwrap();
}

fn woken_jobs(wakes_json: Option<String>) -> Vec<String> {
    let wakes: Vec<Value> = wakes_json
        .map(|json| serde_json::from_str(&json).unwrap())
        .unwrap_or_default();
    let mut jobs: Vec<String> = wakes
        .iter()
        .map(|wake| {
            assert_eq!(wake["action"], "coalesced", "{wake}");
            assert!(wake["wake"].is_i64(), "{wake}");
            wake["job"].as_str().unwrap().to_owned()
        })
        .collect();
    jobs.sort();
    jobs
}

#[tokio::test]
async fn a_project_scoped_row_wakes_only_threads_in_its_project() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    other_project_thread(&db).await;
    let clause = r#"[{"fact":"file_changed","pathPrefix":"src/"}]"#;
    standing_triggers(&db, "watcher", clause).await;
    standing_triggers(&db, "other-watcher", clause).await;

    let write = agent_write(&orch, &db, "writer", "src/a/x.rs").await;
    drain_fact_log(&orch).await;

    let wakes = db
        .query_opt_text(
            "SELECT wakes_json FROM fact_log WHERE identity = ?1",
            (format!("file-change:{write}"),),
        )
        .await
        .unwrap();
    assert_eq!(woken_jobs(wakes), vec!["watcher"]);
    assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'other-watcher-run')",
                (),
            )
            .await
            .unwrap(),
            Some(0),
            "the other project's thread is never woken"
        );

    let consumers = orch.fact_log.index.threads(&db).await.unwrap();
    let mut projects: Vec<(&str, Option<&str>, Option<&str>)> = consumers["file_changed"]
        .iter()
        .map(|consumer| {
            (
                consumer.job_id.as_str(),
                consumer.project_id.as_deref(),
                consumer.project_key.as_deref(),
            )
        })
        .collect();
    projects.sort();
    assert_eq!(
        projects,
        vec![
            ("other-watcher", Some("q"), Some("other")),
            ("watcher", Some("p"), Some("cairn"))
        ]
    );
}

async fn file_change_wakes(db: &cairn_core_base::storage::LocalDb, change: &str) -> Vec<String> {
    woken_jobs(
        db.query_opt_text(
            "SELECT wakes_json FROM fact_log WHERE identity = ?1",
            (format!("file-change:{change}"),),
        )
        .await
        .unwrap(),
    )
}

#[tokio::test]
async fn a_clause_naming_another_project_replaces_the_own_project_scope() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    other_project_thread(&db).await;
    standing_triggers(
        &db,
        "watcher",
        r#"[{"fact":"file_changed","project":"other","pathPrefix":"src/"}]"#,
    )
    .await;

    let in_other = agent_write(&orch, &db, "other-writer", "src/b.rs").await;
    let in_own = agent_write(&orch, &db, "writer", "src/a.rs").await;
    drain_fact_log(&orch).await;

    assert_eq!(file_change_wakes(&db, &in_other).await, vec!["watcher"]);
    assert!(
        file_change_wakes(&db, &in_own).await.is_empty(),
        "an explicit project replaces the default scope"
    );
}

#[tokio::test]
async fn a_clause_naming_a_list_of_projects_hears_each_of_them() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    other_project_thread(&db).await;
    standing_triggers(
        &db,
        "watcher",
        r#"[{"fact":"file_changed","project":["cairn","other"],"pathPrefix":"src/"}]"#,
    )
    .await;

    let in_other = agent_write(&orch, &db, "other-writer", "src/b.rs").await;
    let in_own = agent_write(&orch, &db, "writer", "src/a.rs").await;
    drain_fact_log(&orch).await;

    assert_eq!(file_change_wakes(&db, &in_other).await, vec!["watcher"]);
    assert_eq!(file_change_wakes(&db, &in_own).await, vec!["watcher"]);
}

#[tokio::test]
async fn a_project_less_row_wakes_default_scope_threads_in_every_project_only() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    other_project_thread(&db).await;
    let clause = r#"[{"fact":"github_comment"}]"#;
    standing_triggers(&db, "watcher", clause).await;
    standing_triggers(&db, "other-watcher", clause).await;
    standing_triggers(
        &db,
        "other-writer",
        r#"[{"fact":"github_comment","project":"cairn"}]"#,
    )
    .await;

    let id = cairn_core::routes::mint(
        &orch,
        Mint {
            fact: github_fact(9),
            record_ref: "https://github.com/o/r/issues/1#issuecomment-9".into(),
            record_id: Some("9".into()),
            project_id: None,
            presence: Presence::Away,
            actor_job_id: None,
        },
    )
    .await
    .unwrap()
    .unwrap();
    drain_fact_log(&orch).await;

    assert_eq!(
        woken_jobs(row(&db, id).await.wakes_json),
        vec!["other-watcher", "watcher"]
    );
}

#[test]
fn policy_defaults_and_overrides_come_from_event_log_settings() {
    let temp = tempfile::tempdir().unwrap();
    assert_eq!(EventLogPolicy::load(temp.path()), EventLogPolicy::default());
    std::fs::write(
            temp.path().join("settings.yaml"),
            "eventLog:\n  retention: { default: 7d, attention: 2d, file_changed: nonsense }\n  dispatchTimeout: 5s\n",
        )
        .unwrap();
    let policy = EventLogPolicy::load(temp.path());
    assert_eq!(policy.default_retention_ms, 7 * DAY_MS);
    assert_eq!(policy.retention_ms["attention"], 2 * DAY_MS);
    assert_eq!(
        policy.retention_ms["file_changed"],
        14 * DAY_MS,
        "an unparseable value keeps the default"
    );
    assert_eq!(policy.dispatch_timeout, Duration::from_secs(5));
    assert_eq!(
        (
            policy.wake_window("github_comment"),
            policy.wake_window("file_changed")
        ),
        (
            WakeWindow {
                settle_ms: 30_000,
                max_window_ms: 300_000
            },
            WakeWindow {
                settle_ms: 60_000,
                max_window_ms: 300_000
            }
        ),
        "wake windows default to 30s (60s for file changes) under a 5m cap"
    );
    std::fs::write(
        temp.path().join("settings.yaml"),
        "eventLog:\n  wakeSettle: { default: 10s, attention: 2s }\n  wakeMaxWindow: 1m\n",
    )
    .unwrap();
    let policy = EventLogPolicy::load(temp.path());
    assert_eq!(policy.wake_window("attention").settle_ms, 2_000);
    assert_eq!(policy.wake_window("github_comment").settle_ms, 10_000);
    assert_eq!(policy.wake_window("file_changed").settle_ms, 60_000);
    assert_eq!(policy.wake_max_window_ms, 60_000);
}
