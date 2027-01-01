use std::path::Path;

use cairn_core::internal::orchestrator::base_advance::replay_comparisons::testing::record;
use cairn_core::internal::orchestrator::base_advance::replay_comparisons::{health, render};
use cairn_core::internal::orchestrator::base_advance::ReplayComparison;
use cairn_db::turso::params;

#[tokio::test]
async fn durable_counts_are_per_measurement_and_scope_to_the_owning_project_and_branch() {
    let db = cairn_core_base::storage::migrated_test_db("replay-comparison-health").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
         VALUES ('p', 'default', 'P', 'p', '/repo', 'main', 1, 1),
                ('other', 'default', 'Other', 'other', '/other', 'main', 1, 1);".to_string()
    ).await.unwrap();
    for comparison in [
        ReplayComparison::Unchanged,
        ReplayComparison::Changed {
            gained_paths: vec!["src/gained.rs".into()],
        },
        ReplayComparison::Unreadable {
            reason: "operation budget exhausted".into(),
        },
        ReplayComparison::Unreadable {
            reason: "missing tip".into(),
        },
    ] {
        record(
            &db,
            "p",
            Path::new("/store-a"),
            "branch-a",
            Some("old"),
            Some("new"),
            &comparison,
        )
        .await
        .unwrap();
    }
    record(
        &db,
        "p",
        Path::new("/store-b"),
        "branch-b",
        None,
        None,
        &ReplayComparison::Unreadable {
            reason: "other store".into(),
        },
    )
    .await
    .unwrap();
    record(
        &db,
        "other",
        Path::new("/store-a"),
        "branch-a",
        None,
        None,
        &ReplayComparison::Unreadable {
            reason: "other project".into(),
        },
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE replay_comparisons SET observed_ms = 1 WHERE reason = 'missing tip'",
        params![],
    )
    .await
    .unwrap();

    let now = chrono::Utc::now().timestamp_millis();
    let branch = health(&db, "p", Some("branch-a"), now).await.unwrap();
    assert_eq!(
        (branch.comparisons, branch.unreadable, branch.unreadable_day),
        (4, 2, 1)
    );
    let page = render(&Ok(branch));
    assert!(
        page.contains("branch-a (old → new): `src/gained.rs`"),
        "{page}"
    );
    let project = health(&db, "p", None, now).await.unwrap();
    assert_eq!((project.comparisons, project.unreadable), (5, 3));
    assert_eq!(
        health(&db, "p", Some("empty"), now)
            .await
            .unwrap()
            .comparisons,
        0
    );
}
