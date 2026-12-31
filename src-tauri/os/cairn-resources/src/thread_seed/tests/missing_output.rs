use std::collections::HashMap;

use cairn_core_base::storage::{LocalDb, RowExt};

use super::{thread_fixture, DAY, NOW, THREAD_JOB};
use crate::thread_seed::compose::compose_thread_seed;

async fn child_with_missing_plan(db: &LocalDb, now: i64, age: i64) {
    cairn_core::internal::execution::missing_output::testing::seed_blocked_planner(
        db,
        "i-plan",
        24,
        "job-planner",
        now - age,
    )
    .await;
    db.execute(
        "UPDATE issues SET parent_thread_id = (SELECT thread_id FROM jobs WHERE id = 'job-thread') WHERE id = 'i-plan'",
        (),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn the_census_marks_a_childs_missing_plan() {
    let db = thread_fixture("thread-seed-missing-output.db").await;
    let now = NOW + 100 * DAY;
    child_with_missing_plan(&db, now, 3 * DAY + 2 * 3600 + 5 * 60).await;
    let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
    assert!(
        seed.content.contains(
            "- `cairn://p/prj/24` **active** · blocked: no plan · Plan the backoff\n  \
                 Planner ◼ · no plan · 3d 2h 5m"
        ),
        "the blocked child's census is wrong: {}",
        seed.content
    );
    assert!(!seed.content.contains("awaiting"), "{}", seed.content);
    assert!(
        !seed.content.contains("confirm cairn://p/prj/24"),
        "{}",
        seed.content
    );
    assert!(!seed.content.contains("stale"), "{}", seed.content);
}

#[tokio::test]
async fn a_missing_output_block_sends_nothing_now_or_a_month_later() {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    let db = thread_fixture("thread-seed-missing-output-silent.db")
        .await
        .db;
    let now = NOW + 100 * DAY;
    child_with_missing_plan(&db, now, 3600).await;
    db.execute(
        "UPDATE jobs SET status = 'running' WHERE id = 'job-planner'",
        (),
    )
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let search = Arc::new(SearchIndex::open_or_create(dir.path().join("search")).unwrap());
    let (effect_tx, _effects) = tokio::sync::mpsc::unbounded_channel();
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        dir.path().join("config"),
        crate::test_support::test_surface_ports(),
    )
    .effect_tx(Some(effect_tx))
    .build();
    let sent = || async {
        let mut counts = Vec::new();
        for table in ["messages", "attention_pushes", "turns", "runs"] {
            counts.push(
                db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
                    row.i64(0)
                })
                .await
                .unwrap(),
            );
        }
        counts
    };
    let before = sent().await;

    cairn_core::internal::execution::advancement::recompute_execution_jobs(&orch, "e-i-plan")
        .unwrap();
    assert_eq!(
        db.query_one(
            "SELECT status FROM jobs WHERE id = 'job-planner'",
            (),
            |row| row.text(0)
        )
        .await
        .unwrap(),
        "blocked",
        "the sweep must really block the job, or this proves nothing"
    );

    for at in [now, now + 30 * DAY] {
        let seed = compose_thread_seed(&db, THREAD_JOB, at).await.unwrap();
        assert!(
            seed.content.contains("blocked: no plan"),
            "{}",
            seed.content
        );
        let entries = cairn_core::notifications::read_project(
            &db,
            &db,
            &cairn_core::notifications::HoldRegistry::default(),
            "p",
            cairn_core::notifications::NotificationView::All,
            at,
            &HashMap::new(),
        )
        .await
        .unwrap();
        assert!(
            entries.is_empty(),
            "a missing output waits on its agent, not the operator: {entries:#?}"
        );
    }
    let summary = crate::node::read_node(&orch, "prj", 24, 1, "planner", false)
        .await
        .unwrap();
    assert!(summary.starts_with("# planner [◼]\n"), "{summary}");
    assert!(
        summary.contains("Blocked: its turn ended without `plan` "),
        "{summary}"
    );
    assert!(
        summary.contains(" ago. Nothing resumes it until someone messages it.\n"),
        "{summary}"
    );

    assert_eq!(
        sent().await,
        before,
        "messages, attention pushes, turns and runs are unchanged"
    );
}

#[tokio::test]
async fn the_census_marks_no_missing_output_where_none_is_owed() {
    let cases: [(&str, &str); 3] = [
        (
            "an unconfirmed plan waits on its approver",
            "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES ('a-plan','job-planner','plan','{}',1,'plan',0,1,1)",
        ),
        (
            "a task job owes its parent a return",
            "UPDATE jobs SET parent_job_id = 'job-planner' WHERE id = 'job-planner'",
        ),
        (
            "a merged child is history",
            "UPDATE issues SET status = 'merged' WHERE id = 'i-plan'",
        ),
    ];
    for (index, (case, sql)) in cases.into_iter().enumerate() {
        let db = thread_fixture(&format!("thread-seed-no-missing-output-{index}.db")).await;
        let now = NOW + 100 * DAY;
        child_with_missing_plan(&db, now, 3600).await;
        db.execute(sql, ()).await.unwrap();
        let seed = compose_thread_seed(&db, THREAD_JOB, now).await.unwrap();
        assert!(
            !seed.content.contains("blocked: no"),
            "{case}: {}",
            seed.content
        );
        assert!(
            !seed.content.contains("no plan ·"),
            "{case}: {}",
            seed.content
        );
        if index == 0 {
            assert!(
                seed.content.contains("· awaiting you ·"),
                "{case}: {}",
                seed.content
            );
        }
    }
}
