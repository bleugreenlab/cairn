use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultProjectSource {
    Setting,
    Oldest,
}

impl DefaultProjectSource {
    pub fn word(self) -> &'static str {
        match self {
            Self::Setting => "set",
            Self::Oldest => "oldest project",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultProject {
    pub key: String,
    pub source: DefaultProjectSource,
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FallbackThread {
    pub thread_id: String,
    pub uri: String,
    pub home: cairn_uri::ThreadHome,
}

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
