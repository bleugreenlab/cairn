use crate::error::CairnError;
use crate::models::{CreateThread, Thread};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::threads::queries::get;

pub const WORKSPACE_PROJECT_ID: &str = "workspace";

pub const THREAD_NAME: &str = "general";

#[doc(hidden)]
pub const KICKOFF: &str = "The operator has just added providers and is opening their first conversation in Cairn. The onboarding skill at cairn://skills/onboarding has guidance for helping them get started.";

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
