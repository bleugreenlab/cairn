//! The default project: whose oldest open thread takes unaddressed phone text
//! that neither a native reply-to nor a recent operator message claims.
//!
//! It is the operator's `channels.defaultProject` setting when set, otherwise
//! the workspace's oldest project, read when the text arrives so a workspace
//! that never set it still has an answer. The thread is the project's oldest
//! open top-level thread, whatever it is called
//! ([`crate::threads::oldest_open_thread`]). A default project with no open
//! thread is refused by name rather than falling through elsewhere, and no
//! thread is created or reopened for the text.

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

/// Where the default project came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultProjectSource {
    /// The operator's `channels.defaultProject` setting.
    Setting,
    /// No setting: the workspace's oldest project.
    Oldest,
}

impl DefaultProjectSource {
    /// The word `cairn://channels` renders it as.
    pub fn word(self) -> &'static str {
        match self {
            Self::Setting => "set",
            Self::Oldest => "oldest project",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultProject {
    /// The canonical project key.
    pub key: String,
    pub source: DefaultProjectSource,
}

/// The default project: the setting, else the oldest project across every
/// database by `(created_at, key)`. `None` only when the workspace has no
/// project at all.
pub async fn resolve(orch: &Orchestrator) -> Result<Option<DefaultProject>, String> {
    let configured = crate::config::settings::load_settings(&orch.config_dir)
        .channels
        .default_project
        .map(|key| cairn_uri::canonical_project(key.trim()))
        .filter(|key| !key.is_empty());
    if let Some(key) = configured {
        return Ok(Some(DefaultProject {
            key,
            source: DefaultProjectSource::Setting,
        }));
    }
    let mut oldest: Option<(i64, String)> = None;
    for db in orch.db.all_dbs().await {
        let projects = db
            .query_all("SELECT key, created_at FROM projects", (), |row| {
                Ok((row.text(0)?, row.i64(1)?))
            })
            .await
            .map_err(|error| error.to_string())?;
        for (key, created_at) in projects {
            let candidate = (created_at, cairn_uri::canonical_project(&key));
            if oldest.as_ref().is_none_or(|current| candidate < *current) {
                oldest = Some(candidate);
            }
        }
    }
    Ok(oldest.map(|(_, key)| DefaultProject {
        key,
        source: DefaultProjectSource::Oldest,
    }))
}

/// The thread unaddressed text falls back to in a project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FallbackThread {
    pub thread_id: String,
    /// `cairn://p/{project}/{home}`.
    pub uri: String,
    pub home: cairn_uri::ThreadHome,
}

/// The oldest open thread of the project with key `project`, or `None` when
/// the project has no open thread or does not exist.
pub async fn fallback_thread(
    orch: &Orchestrator,
    project: &str,
) -> Result<Option<FallbackThread>, String> {
    let project = cairn_uri::canonical_project(project);
    let db = orch.db.for_project(&project).await;
    let Some(project_id) = db
        .query_opt_text("SELECT id FROM projects WHERE key = ?1", (project.clone(),))
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let thread = crate::threads::oldest_open_thread(&db, &project_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(thread.map(|thread| FallbackThread {
        uri: cairn_uri::build_thread_uri(&project, &thread.home),
        thread_id: thread.thread_id,
        home: thread.home,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Projects `old` (created at 10), `young` (at 20) and `empty` (at 30).
    /// `young` has `roadmap` (born at 5), `release` (at 7) and a child of
    /// `roadmap` born earlier than both; `old`'s only thread is closed and
    /// `empty` has none. `settings` is the settings file's text.
    async fn orchestrator(settings: &str) -> Orchestrator {
        use crate::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        local
            .execute_script(
                "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
                 INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
                 VALUES ('p-young','w','Young','young','/tmp/young',20,20),
                        ('p-old','w','Old','old','/tmp/old',10,10),
                        ('p-empty','w','Empty','empty','/tmp/empty',30,30);
                 INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
                 VALUES ('t-roadmap', 'p-young', 'roadmap', 'active', 5, 5),
                        ('t-release', 'p-young', 'release', 'active', 7, 7),
                        ('t-old', 'p-old', 'triage', 'closed', 1, 1);
                 INSERT INTO threads
                     (id, project_id, name, status, created_at, updated_at, parent_thread_id)
                 VALUES ('t-child', 'p-young', 'latency', 'active', 1, 1, 't-roadmap');",
            )
            .await
            .unwrap();
        let config_dir = tempfile::tempdir().unwrap().keep();
        std::fs::write(
            crate::config::settings::get_settings_path(&config_dir),
            settings,
        )
        .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    #[tokio::test]
    async fn the_setting_wins_over_the_oldest_project() {
        let orch = orchestrator("channels:\n  defaultProject: YOUNG\n").await;
        assert_eq!(
            resolve(&orch).await.unwrap(),
            Some(DefaultProject {
                key: "young".into(),
                source: DefaultProjectSource::Setting,
            })
        );
        let unset = orchestrator("channels: {}\n").await;
        assert_eq!(
            resolve(&unset).await.unwrap().map(|project| project.key),
            Some("old".into())
        );
    }

    async fn fallback(orch: &Orchestrator, project: &str) -> Option<(String, String)> {
        fallback_thread(orch, project)
            .await
            .unwrap()
            .map(|thread| (thread.thread_id, thread.uri))
    }

    fn set_thread(orch: &Orchestrator, sql: &str) -> impl std::future::Future<Output = ()> {
        let db = orch.db.local.clone();
        let sql = sql.to_string();
        async move { db.execute_script(sql).await.unwrap() }
    }

    #[tokio::test]
    async fn the_oldest_open_top_level_thread_takes_the_fallback_whatever_its_name() {
        let orch = orchestrator("channels: {}\n").await;
        assert_eq!(
            fallback(&orch, "Young").await,
            Some(("t-roadmap".into(), "cairn://p/young/roadmap".into())),
            "the older top-level thread, never the even older child"
        );

        set_thread(
            &orch,
            "UPDATE threads SET name = 'launch' WHERE id = 't-roadmap'",
        )
        .await;
        assert_eq!(
            fallback(&orch, "young").await,
            Some(("t-roadmap".into(), "cairn://p/young/launch".into())),
            "a renamed thread keeps its place"
        );

        set_thread(
            &orch,
            "UPDATE threads SET status = 'closed' WHERE id = 't-roadmap'",
        )
        .await;
        assert_eq!(
            fallback(&orch, "young").await,
            Some(("t-release".into(), "cairn://p/young/release".into())),
            "closing the oldest moves the fallback to the next oldest"
        );
    }

    #[tokio::test]
    async fn a_project_without_an_open_thread_has_no_fallback() {
        let orch = orchestrator("channels: {}\n").await;
        assert_eq!(fallback(&orch, "old").await, None, "every thread closed");
        assert_eq!(fallback(&orch, "empty").await, None, "no thread at all");
        assert_eq!(fallback(&orch, "missing").await, None, "no such project");
    }
}
