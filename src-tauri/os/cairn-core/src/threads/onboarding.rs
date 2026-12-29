use crate::error::CairnError;
use crate::models::Thread;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::threads::queries::get;

pub const WORKSPACE_PROJECT_ID: &str = "workspace";

pub const THREAD_NAME: &str = "general";

#[doc(hidden)]
pub const KICKOFF: &str = "The operator has just added providers and is opening their first conversation in Cairn. The onboarding skill at cairn://skills/onboarding has guidance for helping them get started.";

// WHY: root exists from the workspace's first boot, and the app shows first-run setup
// until this names a thread, so a root nobody has written to does not count.
pub async fn find(db: &LocalDb) -> Result<Option<Thread>, CairnError> {
    if let Some(root) = super::root::find(db, WORKSPACE_PROJECT_ID).await? {
        if has_messages(db, &root.id).await? {
            return Ok(Some(root));
        }
    }
    let home = cairn_uri::ThreadHome::top(THREAD_NAME.to_string());
    let id = match cairn_core_base::threads::address::active_thread_in_project(
        db,
        WORKSPACE_PROJECT_ID,
        &home,
    )
    .await?
    {
        Some(resolved) => Some(resolved.thread_id),
        None => super::oldest_open_thread(db, WORKSPACE_PROJECT_ID)
            .await?
            .map(|open| open.thread_id),
    };
    match id {
        Some(id) => Ok(get(db, &id).await?.filter(|thread| !thread.is_root)),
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
            let fresh = super::root::RootSource::Fresh {
                declined: Vec::new(),
            };
            let root = super::root::initialize(db, WORKSPACE_PROJECT_ID, fresh).await?;
            super::route_initial_provider(orch, &root.thread.id).await;
            (root.thread, root.created)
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
