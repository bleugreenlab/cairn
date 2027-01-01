use super::*;
use serde_json::json;

async fn seeded_db() -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db("placement-defaults.db").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
         INSERT INTO threads (id, project_id, name, created_at, updated_at)
           VALUES ('t-exec', 'p', 'execution', 2, 2);
         INSERT INTO jobs (id, parent_job_id, project_id, status, node_name, uri_segment, created_at, updated_at)
           VALUES ('j-node', NULL, 'p', 'running', 'builder', 'builder', 3, 3);
         INSERT INTO jobs (id, parent_job_id, thread_id, project_id, status, node_name, uri_segment, created_at, updated_at)
           VALUES ('j-session', NULL, 't-exec', 'p', 'running', 'thread', 'thread', 4, 4);
         INSERT INTO jobs (id, parent_job_id, thread_id, project_id, status, node_name, uri_segment, created_at, updated_at)
           VALUES ('j-task', 'j-session', 't-exec', 'p', 'running', 'probe', 'probe', 5, 5);",
    )
    .await
    .unwrap();
    db
}

fn named(name: &str) -> ExecutorSelector {
    ExecutorSelector {
        name: Some(name.to_string()),
        ..ExecutorSelector::default()
    }
}

fn on(os: &str) -> ExecutorSelector {
    ExecutorSelector {
        os: Some(os.to_string()),
        ..ExecutorSelector::default()
    }
}

#[tokio::test]
async fn a_default_round_trips_for_each_owner_kind_and_clears() {
    let db = seeded_db().await;
    for owner in [
        DefaultOwner::Job("j-node".into()),
        DefaultOwner::Thread("t-exec".into()),
    ] {
        let stored = store(&db, &owner, &on("macos"), "operator", 100)
            .await
            .unwrap();
        assert_eq!(load(&db, &owner).await.unwrap(), Some(stored));
        store(&db, &owner, &on("linux"), "operator", 200)
            .await
            .unwrap();
        let loaded = load(&db, &owner).await.unwrap().unwrap();
        assert_eq!(loaded.selector, on("linux"));
        assert_eq!(loaded.set_at, 200);
        assert!(clear(&db, &owner).await.unwrap());
        assert_eq!(load(&db, &owner).await.unwrap(), None);
        assert!(!clear(&db, &owner).await.unwrap());
    }
}

#[tokio::test]
async fn a_task_never_reads_its_parents_default() {
    let db = seeded_db().await;
    store(
        &db,
        &DefaultOwner::Thread("t-exec".into()),
        &on("linux"),
        "operator",
        100,
    )
    .await
    .unwrap();
    let (session, _) = for_job_work(&db, "j-session").await;
    assert_eq!(session.map(|default| default.selector), Some(on("linux")));
    assert_eq!(for_job_work(&db, "j-task").await, (None, None));
}

#[tokio::test]
async fn a_cleared_default_places_freely_and_is_noticed_once() {
    let db = seeded_db().await;
    let node = DefaultOwner::Job("j-node".into());
    store(&db, &node, &on("linux"), "operator", 100)
        .await
        .unwrap();
    db.execute(
        "UPDATE placement_defaults SET cleared_reason = 'gone', cleared_at = 300 WHERE job_id = 'j-node'",
        (),
    )
    .await
    .unwrap();
    assert!(load(&db, &node)
        .await
        .unwrap()
        .unwrap()
        .orientation_line()
        .is_none());
    let (default, notice) = for_job_work(&db, "j-node").await;
    assert_eq!(default, None);
    let notice = notice.expect("the first result after clearing carries the note");
    assert!(notice.contains("{executor:{os:"), "{notice}");
    assert!(!notice.contains("name:"), "{notice}");
    assert_eq!(for_job_work(&db, "j-node").await, (None, None));
    assert_eq!(take_clear_notice(&db, &node).await.unwrap(), None);
}

#[test]
fn a_default_states_a_platform_and_never_names_a_machine() {
    assert!(parse_selector(&json!({"os": "linux", "requiredToolchains": ["rust"]})).is_ok());
    assert!(parse_selector(&json!({"requiredToolchains": ["rust"]})).is_ok());
    let refused = parse_selector(&json!({"name": "bbs"})).unwrap_err();
    for guidance in [
        "{os:",
        "cairn:~/terminal/",
        "cairn:~/repl/",
        "executor:{name:\"bbs\"}",
    ] {
        assert!(refused.contains(guidance), "{guidance}: {refused}");
    }
    parse_selector(&json!({"name": "bbs", "os": "linux"})).unwrap_err();
    parse_selector(&json!({})).unwrap_err();
    parse_selector(&json!({"os": "plan9"})).unwrap_err();
    assert!(parse_selector(&json!({"containment": {}})).is_err());
}

#[test]
fn a_resident_refusal_under_a_default_names_a_way_out_that_works() {
    let default = PlacementDefault {
        selector: on("linux"),
        set_by: "operator".into(),
        set_at: 100,
        cleared: None,
    };
    resident_outcome(
        Some(&default),
        Err("terminal `dev` was not started: REPL `x` holds this job's environment on **mac**, which does not match **bbs**. Stop it first, or create terminal `dev` without `executor` to join it on **mac**. Nothing was started.".into()),
    )
    .unwrap_err();

    resident_outcome(
        Some(&default),
        Err("REPL `x` is already running on **mac**, which does not match the executor this create names. Stop it first (write cairn:~/repl/x mode delete), or create it without `executor`.".into()),
    )
    .unwrap_err();

    let crate::residency::ResidentPlacement::Refuse(real) =
        crate::residency::decide_resident_placement(
            "terminal `dev`",
            Some(&named("bbs")),
            Some(&crate::residency::ResidentHome {
                executor_name: "mac".into(),
                satisfies_selector: Some(false),
                fence_gap: None,
                live: vec!["REPL `x`".into()],
            }),
        )
    else {
        panic!("a live process on a refused machine refuses the create");
    };
    let rewritten = resident_outcome(Some(&default), Err(real)).unwrap_err();
    assert!(!rewritten.contains("without `executor`"), "{rewritten}");
}
