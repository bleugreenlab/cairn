use crate::error::CairnError;
use crate::models::{CreateThread, Thread};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::threads::queries::get;

pub const WORKSPACE_PROJECT_ID: &str = "workspace";

pub const THREAD_NAME: &str = "general";

const KICKOFF: &str = "The operator has just added providers and is opening their first conversation in Cairn. The onboarding skill at cairn://skills/onboarding has guidance for helping them get started.";

pub async fn find(db: &LocalDb) -> Result<Option<Thread>, CairnError> {
    let home = cairn_uri::ThreadHome::top(THREAD_NAME.to_string());
    let id = match super::active_thread_in_project(db, WORKSPACE_PROJECT_ID, &home).await? {
        Some(resolved) => Some(resolved.thread_id),
        None => super::oldest_open_thread(db, WORKSPACE_PROJECT_ID)
            .await?
            .map(|open| open.thread_id),
    };
    match id {
        Some(id) => get(db, &id).await,
        None => Ok(None),
    }
}

pub struct Started {
    pub thread: Thread,
    pub created: bool,
}

pub async fn start(orch: &Orchestrator, db: &LocalDb) -> Result<Started, CairnError> {
    let (thread, created) = match find(db).await? {
        Some(thread) => (thread, false),
        None => {
            let thread = super::crud::create_with_admission(
                orch,
                db,
                CreateThread {
                    project_id: WORKSPACE_PROJECT_ID.to_string(),
                    name: Some(THREAD_NAME.to_string()),
                    jurisdiction: None,
                    definition: None,
                    model: None,
                    parent_thread_id: None,
                },
            )
            .await?;
            (thread, true)
        }
    };
    // WHY: the thread commits before its kickoff is delivered, so a failed
    // delivery or an exit between the two leaves a silent thread; any later
    // start delivers it while the thread has no message at all.
    if !has_messages(db, &thread.id).await? {
        kick_off(orch, db, &thread.id).await?;
    }
    Ok(Started { thread, created })
}

async fn has_messages(db: &LocalDb, thread_id: &str) -> Result<bool, CairnError> {
    let thread_id = thread_id.to_string();
    Ok(db
        .read(move |conn| {
            let thread_id = thread_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM messages WHERE channel_id = ?1 LIMIT 1",
                        cairn_db::turso::params![thread_id],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await?)
}

async fn kick_off(orch: &Orchestrator, db: &LocalDb, thread_id: &str) -> Result<(), CairnError> {
    let reporter = &crate::messages::reporters::ONBOARDING;
    crate::messages::delivery::append_thread_message(
        orch,
        db,
        thread_id,
        crate::messages::delivery::ThreadSender::System {
            name: reporter.name,
            uri: reporter.uri,
        },
        KICKOFF,
        reporter.urgency,
    )
    .await
    .map_err(CairnError::Internal)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};
    use std::sync::Arc;

    async fn seeded(name: &str) -> (Arc<LocalDb>, Orchestrator) {
        let db = Arc::new(migrated_test_db(name).await);
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
             VALUES ('workspace', 'default', 'Workspace', 'WS', '/tmp/ws', 1, 1, 1)",
            (),
        )
        .await
        .unwrap();
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        (db, orch)
    }

    async fn open_threads(db: &LocalDb) -> usize {
        cairn_core_base::threads::queries::list(db, WORKSPACE_PROJECT_ID)
            .await
            .unwrap()
            .len()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn starting_twice_makes_one_general_thread_kicked_off_by_the_system() {
        let (db, orch) = seeded("onboarding-start-twice").await;
        assert!(find(&db).await.unwrap().is_none());
        assert_eq!(open_threads(&db).await, 0);

        let first = start(&orch, &db).await.unwrap();
        assert!(first.created);
        assert_eq!(first.thread.name, THREAD_NAME);
        assert_eq!(first.thread.definition, None);
        let second = start(&orch, &db).await.unwrap();
        assert!(!second.created);
        assert_eq!(second.thread.id, first.thread.id);
        assert_eq!(open_threads(&db).await, 1);

        assert_eq!(
            kickoffs(&db, &first.thread.id).await,
            [(
                crate::messages::reporters::ONBOARDING.name.to_owned(),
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
        let silent = crate::threads::crud::create_with_admission(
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
                crate::messages::reporters::ONBOARDING.name.to_owned(),
                KICKOFF.to_owned()
            )]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_renamed_general_thread_is_still_the_one_started() {
        let (db, orch) = seeded("onboarding-renamed").await;
        let first = start(&orch, &db).await.unwrap();
        crate::threads::crud::update(
            &db,
            crate::models::UpdateThread {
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
        assert_eq!(open_threads(&db).await, 1);
    }
}
