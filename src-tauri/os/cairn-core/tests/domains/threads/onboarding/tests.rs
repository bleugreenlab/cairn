use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::CreateThread;
use cairn_core::threads::onboarding::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};
use std::sync::Arc;

async fn seeded(name: &str) -> (Arc<LocalDb>, Orchestrator) {
    let db = Arc::new(migrated_test_db(name).await);
    let root = tempfile::tempdir().unwrap().keep();
    let services = Arc::new(TestServicesBuilder::new().build());
    cairn_core::projects::crud::seed_workspace_project_db(&db, services.clock.as_ref(), &root)
        .await
        .unwrap();
    let state = Arc::new(DbState::new(
        db.clone(),
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    let orch = Orchestrator::builder(
        state,
        services,
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    (db, orch)
}

async fn open_threads(db: &LocalDb) -> usize {
    cairn_core_base::threads::queries::list(db, WORKSPACE_PROJECT_ID)
        .await
        .unwrap()
        .len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn starting_twice_kicks_off_the_workspace_root_once() {
    let (db, orch) = seeded("onboarding-start-twice").await;
    assert_eq!(open_threads(&db).await, 1, "a fresh workspace has its root");
    assert!(
        find(&db).await.unwrap().is_none(),
        "a root nobody has written to is not a finished first run"
    );

    let first = start(&orch, &db).await.unwrap();
    assert!(!first.created);
    assert!(first.thread.is_root);
    assert_eq!(first.thread.definition, None);
    let second = start(&orch, &db).await.unwrap();
    assert!(!second.created);
    assert_eq!(second.thread.id, first.thread.id);
    assert_eq!(open_threads(&db).await, 1);
    assert_eq!(
        find(&db).await.unwrap().map(|thread| thread.id),
        Some(first.thread.id.clone())
    );

    assert_eq!(
        kickoffs(&db, &first.thread.id).await,
        [(
            cairn_core::messages::reporters::ONBOARDING.name.to_owned(),
            KICKOFF.to_owned()
        )]
    );
}

async fn kickoffs(db: &LocalDb, thread_id: &str) -> Vec<(String, String)> {
    let thread_id = thread_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT sender_name, content FROM messages WHERE channel_id = ?1",
                    cairn_db::turso::params![thread_id],
                )
                .await?;
            let mut senders = Vec::new();
            while let Some(row) = rows.next().await? {
                senders.push((row.get::<String>(0)?, row.get::<String>(1)?));
            }
            Ok(senders)
        })
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_general_thread_left_without_its_kickoff_gets_it_on_the_next_start() {
    let (db, orch) = seeded("onboarding-unkicked").await;
    let silent = cairn_core::threads::crud::create_with_admission(
        &orch,
        &db,
        CreateThread {
            project_id: WORKSPACE_PROJECT_ID.to_string(),
            name: Some(THREAD_NAME.to_string()),
            jurisdiction: None,
            definition: None,
            model: None,
            parent_thread_id: None,
        },
    )
    .await
    .unwrap();
    assert!(kickoffs(&db, &silent.id).await.is_empty());

    let started = start(&orch, &db).await.unwrap();
    assert!(!started.created);
    assert_eq!(started.thread.id, silent.id);
    start(&orch, &db).await.unwrap();
    assert_eq!(
        kickoffs(&db, &silent.id).await,
        [(
            cairn_core::messages::reporters::ONBOARDING.name.to_owned(),
            KICKOFF.to_owned()
        )]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renamed_general_thread_is_still_the_one_started() {
    let (db, orch) = seeded("onboarding-renamed").await;
    let general = cairn_core::threads::crud::create(
        &db,
        CreateThread {
            project_id: WORKSPACE_PROJECT_ID.to_string(),
            name: Some(THREAD_NAME.to_string()),
            jurisdiction: None,
            definition: None,
            model: None,
            parent_thread_id: None,
        },
    )
    .await
    .unwrap();
    let first = start(&orch, &db).await.unwrap();
    assert_eq!(first.thread.id, general.id);
    cairn_core::threads::crud::update(
        &db,
        cairn_core::models::UpdateThread {
            id: first.thread.id.clone(),
            name: Some("first-steps".into()),
            jurisdiction: None,
            definition: None,
            status: None,
            model: None,
        },
    )
    .await
    .unwrap();
    let again = start(&orch, &db).await.unwrap();
    assert!(!again.created);
    assert_eq!(again.thread.id, first.thread.id);
    assert_eq!(again.thread.name, "first-steps");
    assert_eq!(open_threads(&db).await, 2);
}
