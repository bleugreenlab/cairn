use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::projects::impact::testing::{note_base_advance, Graphs};
use cairn_core::projects::impact::{current, ImpactView};
use cairn_db::turso::params;
use std::sync::Arc;
use std::time::Duration;

fn graphs(ids: &[&str]) -> Graphs {
    let graphs = Graphs::default();
    for id in ids {
        assert!(graphs.claim(id));
    }
    graphs
}

#[test]
fn a_refresh_is_claimed_once_and_released_with_its_error() {
    let graphs = graphs(&["p"]);
    assert!(!graphs.claim("p"));
    graphs.finish("p", Some("no objects"));
    assert_eq!(graphs.error("p").as_deref(), Some("no objects"));
    assert!(graphs.claim("p"), "a failed project can be tried again");
    assert_eq!(graphs.error("p"), None);
}

#[test]
fn idle_projects_are_dropped_unless_they_are_refreshing() {
    let graphs = graphs(&["busy", "quiet"]);
    graphs.finish("quiet", None);
    assert!(graphs.drop_idle(Duration::from_secs(60)));
    assert_eq!(graphs.projects().len(), 2);
    assert!(graphs.drop_idle(Duration::ZERO));
    assert_eq!(graphs.projects(), ["busy"]);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_read_reports_warming_while_the_first_build_waits() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    cairn_codec::testutil::init_repo(repo.path());
    cairn_codec::testutil::write_file(repo.path(), "a.ts", b"export const a = 1;\n");
    let head = cairn_codec::testutil::commit_all(repo.path(), "one");
    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let store = cairn_core_base::jj::project_store_dir(home.path(), repo.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
    let db = cairn_core_base::storage::migrated_test_db("impact-warming.db").await;
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
         VALUES ('p', 'default', 'P', 'prj', ?1, 'main', 1, 1)",
        params![repo.path().to_string_lossy().as_ref()],
    )
    .await
    .unwrap();
    let search =
        cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search")).unwrap();
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(
            Arc::new(db),
            Arc::new(search),
        )),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .jj_binary_path(bin)
    .build();
    crate::common::unit_test_defaults(&orch);
    let graphs = Graphs::of(&orch);

    note_base_advance(&orch, "p", &repo.path().to_string_lossy(), "main");
    assert!(
        graphs.projects().is_empty(),
        "an advance builds nothing for a project nobody asked about"
    );

    let held = graphs.hold_builds().await;
    let view = current(&orch, &orch.db.local, "p").await.unwrap();
    assert!(matches!(view, ImpactView::Warming { head: ref at } if *at == head));
    drop(held);
    let view = current(&orch, &orch.db.local, "p").await.unwrap();
    assert!(
        matches!(view, ImpactView::Ready { ref graph, newer: None, .. } if graph.commit() == head)
    );
}
