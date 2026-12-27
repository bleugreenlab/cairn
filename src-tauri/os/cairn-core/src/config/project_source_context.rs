use std::path::{Path, PathBuf};

use cairn_config::project_source::{ConfigSourceKind, ProjectConfigSource};
use cairn_workflow::advancement::{ProjectDefaultBranchRow, ProjectDefaultBranches};

use cairn_core_base::project_config_store::{ProjectConfigStore, WorkspaceSnapshot};
use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone)]
pub struct ProjectSourceContext {
    pub project_id: String,
    pub project_key: String,
    pub checkout: PathBuf,
    pub workspace: Option<WorkspaceSnapshot>,
    pub stored_default_branch: Option<String>,
}

impl ProjectSourceContext {
    pub async fn load(db: &LocalDb, project_id: &str) -> Result<Self, String> {
        Self::load_in(db, &cairn_common::paths::cairn_home(), project_id).await
    }

    pub fn load_blocking(db: &LocalDb, project_id: &str) -> Result<Self, String> {
        cairn_core_base::storage::run_db_blocking(|| Self::load(db, project_id))
    }

    pub fn load_in_blocking(db: &LocalDb, home: &Path, project_id: &str) -> Result<Self, String> {
        cairn_core_base::storage::run_db_blocking(|| Self::load_in(db, home, project_id))
    }

    pub async fn load_in(db: &LocalDb, home: &Path, project_id: &str) -> Result<Self, String> {
        let (project_key, repo_path, source, stored_default_branch) = db
            .query_opt(
                "SELECT key, repo_path, config_source, default_branch FROM projects WHERE id = ?1",
                (project_id.to_string(),),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?)),
            )
            .await
            .map_err(|error| {
                format!("failed to read the config source of project {project_id}: {error}")
            })?
            .ok_or_else(|| format!("project {project_id} not found"))?;
        let mut context = Self::from_row(home, project_id, project_key, repo_path, &source).await?;
        context.stored_default_branch = stored_default_branch;
        Ok(context)
    }

    pub async fn load_at_revision(
        db: &LocalDb,
        home: &Path,
        project_id: &str,
        revision: &cairn_config::project_source::ConfigRevision,
    ) -> Result<Self, String> {
        use cairn_config::project_source::ConfigRevision;
        revision.validate_for_project(project_id)?;
        let (project_key, repo_path, source, stored_default_branch) = db
            .query_opt(
                "SELECT key, repo_path, config_source, default_branch FROM projects WHERE id=?1",
                (project_id.to_string(),),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?)),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("project {project_id} not found"))?;
        if repo_path.trim().is_empty() {
            return Err(format!(
                "project {project_id} has no checkout registered on this machine"
            ));
        }
        let workspace = match (ConfigSourceKind::parse(&source)?, revision) {
            (ConfigSourceKind::InTree, ConfigRevision::InTreeCommit(_)) => None,
            (ConfigSourceKind::Workspace, ConfigRevision::WorkspaceCommit { sha, .. }) => {
                let home = home.to_path_buf();
                let project = project_id.to_string();
                let sha = sha.clone();
                Some(
                    tokio::task::spawn_blocking(move || {
                        ProjectConfigStore::open(&home, &project)?.snapshot_at(&sha)
                    })
                    .await
                    .map_err(|error| error.to_string())??,
                )
            }
            _ => {
                return Err("recorded check revision disagrees with selected project source".into())
            }
        };
        Ok(Self {
            project_id: project_id.into(),
            project_key,
            checkout: repo_path.into(),
            workspace,
            stored_default_branch,
        })
    }

    pub async fn from_row(
        home: &Path,
        project_id: &str,
        project_key: String,
        repo_path: String,
        source: &str,
    ) -> Result<Self, String> {
        let kind = ConfigSourceKind::parse(source)
            .map_err(|error| format!("project {project_id}: {error}"))?;
        if repo_path.trim().is_empty() {
            return Err(format!(
                "project {project_id} has no checkout registered on this machine"
            ));
        }
        let workspace = match kind {
            ConfigSourceKind::InTree => None,
            ConfigSourceKind::Workspace => {
                let home = home.to_path_buf();
                let id = project_id.to_string();
                let snapshot =
                    tokio::task::spawn_blocking(move || ProjectConfigStore::current(&home, &id))
                        .await
                        .map_err(|error| format!("workspace config snapshot task failed: {error}"))?
                        .map_err(|error| {
                            format!(
                                "project {project_id}: workspace config store unavailable: {error}"
                            )
                        })?;
                Some(snapshot)
            }
        };
        Ok(Self {
            project_id: project_id.to_string(),
            project_key,
            checkout: PathBuf::from(repo_path),
            workspace,
            stored_default_branch: None,
        })
    }

    pub fn effective_default_branch(&self) -> String {
        super::project_settings::effective_default_branch(
            Some(&self.source()),
            self.stored_default_branch.as_deref(),
        )
    }

    pub fn kind(&self) -> ConfigSourceKind {
        if self.workspace.is_some() {
            ConfigSourceKind::Workspace
        } else {
            ConfigSourceKind::InTree
        }
    }

    pub fn is_workspace(&self) -> bool {
        self.workspace.is_some()
    }

    pub fn source(&self) -> ProjectConfigSource<'_> {
        self.source_for_checkout(&self.checkout)
    }

    pub fn source_for_checkout<'a>(&'a self, checkout: &'a Path) -> ProjectConfigSource<'a> {
        match &self.workspace {
            Some(snapshot) => ProjectConfigSource::Workspace { snapshot },
            None => ProjectConfigSource::InTree { checkout },
        }
    }
}

pub struct SourceDefaultBranches {
    home: PathBuf,
}

impl SourceDefaultBranches {
    pub fn shared(home: &Path) -> std::sync::Arc<dyn ProjectDefaultBranches> {
        std::sync::Arc::new(Self {
            home: home.to_path_buf(),
        })
    }
}

#[async_trait::async_trait]
impl ProjectDefaultBranches for SourceDefaultBranches {
    async fn effective_default_branch(
        &self,
        project: ProjectDefaultBranchRow<'_>,
    ) -> Result<String, String> {
        let kind = ConfigSourceKind::parse(project.config_source)
            .map_err(|error| format!("project {}: {error}", project.project_id))?;
        if kind == ConfigSourceKind::InTree && project.checkout.trim().is_empty() {
            return Ok(crate::config::project_settings::effective_default_branch(
                None,
                project.stored_default_branch,
            ));
        }
        let context = ProjectSourceContext::from_row(
            &self.home,
            project.project_id,
            project.project_key.to_string(),
            project.checkout.to_string(),
            project.config_source,
        )
        .await?;
        Ok(crate::config::project_settings::effective_default_branch(
            Some(&context.source()),
            project.stored_default_branch,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::PrincipalRef;

    async fn migrated_db() -> LocalDb {
        let temp = tempfile::tempdir().unwrap();
        LocalDb::open_migrated_for_test(temp.keep().join("cairn.db"))
            .await
            .unwrap()
    }

    async fn insert_project(db: &LocalDb, id: &str, repo_path: &str, source: Option<&str>) {
        let (columns, value) = match source {
            Some(source) => (", config_source", format!(", '{source}'")),
            None => ("", String::new()),
        };
        db.execute(
            format!(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, repository_id,
                    context, docs_enabled, default_branch, next_issue_number, created_at,
                    updated_at, is_workspace{columns})
                 VALUES (?1, 'default', ?1, ?1, ?2, ?1, '', 1, 'main', 1, 0, 0, 0{value})"
            ),
            (id.to_string(), repo_path.to_string()),
        )
        .await
        .unwrap();
    }

    fn creator() -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: "test-device".into(),
        }
    }

    #[tokio::test]
    async fn existing_rows_default_to_in_tree_and_read_the_checkout() {
        let db = migrated_db().await;
        let home = tempfile::tempdir().unwrap();
        let checkout = tempfile::tempdir().unwrap();
        insert_project(&db, "legacy", &checkout.path().to_string_lossy(), None).await;

        let context = ProjectSourceContext::load_in(&db, home.path(), "legacy")
            .await
            .unwrap();
        assert_eq!(context.kind(), ConfigSourceKind::InTree);
        assert!(matches!(
            context.source(),
            ProjectConfigSource::InTree { checkout: path } if path == checkout.path()
        ));
        assert!(!home.path().join("project-config").exists());
        let caller_checkout = checkout.path().join("existing-caller-subdirectory");
        assert!(matches!(
            context.source_for_checkout(&caller_checkout),
            ProjectConfigSource::InTree { checkout: path } if path == caller_checkout
        ));
    }

    #[tokio::test]
    async fn workspace_rows_pin_the_store_snapshot_by_stable_id() {
        let db = migrated_db().await;
        let home = tempfile::tempdir().unwrap();
        let checkout = tempfile::tempdir().unwrap();
        insert_project(
            &db,
            "stable-id",
            &checkout.path().to_string_lossy(),
            Some("workspace"),
        )
        .await;
        ProjectConfigStore::initialize(home.path(), "stable-id", &creator()).unwrap();
        db.execute(
            "UPDATE projects SET key = 'renamed' WHERE id = 'stable-id'",
            (),
        )
        .await
        .unwrap();

        let context = ProjectSourceContext::load_in(&db, home.path(), "stable-id")
            .await
            .unwrap();
        assert!(context.is_workspace());
        assert_eq!(context.project_key, "renamed");
        assert_eq!(context.checkout, checkout.path());
        assert!(matches!(
            context.source(),
            ProjectConfigSource::Workspace { .. }
        ));
        assert!(matches!(
            context.source_for_checkout(Path::new("/planted-other-checkout")),
            ProjectConfigSource::Workspace { .. }
        ));
        let snapshot = context.workspace.as_ref().unwrap();
        let revision = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
            project_id: "stable-id".into(),
            sha: snapshot.sha().into(),
        };
        let store = ProjectConfigStore::open(home.path(), "stable-id").unwrap();
        store
            .transaction(
                snapshot.sha(),
                &creator(),
                "later configuration",
                &[cairn_core_base::project_config_store::StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: b"setupCommands: [later]\n".to_vec(),
                }],
            )
            .unwrap();
        std::fs::remove_dir_all(snapshot.definitions_root()).unwrap();
        let recovered =
            ProjectSourceContext::load_at_revision(&db, home.path(), "stable-id", &revision)
                .await
                .unwrap();
        let old = recovered.workspace.as_ref().unwrap();
        assert_eq!(old.sha(), snapshot.sha());
        assert!(old.file("config.yaml").unwrap().is_none());
        assert!(old.definitions_root().exists());
        let missing = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
            project_id: "stable-id".into(),
            sha: "0".repeat(40),
        };
        assert!(
            ProjectSourceContext::load_at_revision(&db, home.path(), "stable-id", &missing)
                .await
                .is_err()
        );
        let checkout = cairn_config::project_source::ConfigRevision::InTreeCheckout;
        assert!(
            ProjectSourceContext::load_at_revision(&db, home.path(), "stable-id", &checkout)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_workspace_row_without_its_store_is_an_error_not_in_tree() {
        let db = migrated_db().await;
        let home = tempfile::tempdir().unwrap();
        let checkout = tempfile::tempdir().unwrap();
        insert_project(
            &db,
            "storeless",
            &checkout.path().to_string_lossy(),
            Some("workspace"),
        )
        .await;
        assert!(ProjectSourceContext::load_in(&db, home.path(), "storeless")
            .await
            .is_err());
    }

    #[tokio::test]
    async fn missing_rows_and_unregistered_checkouts_are_errors() {
        let db = migrated_db().await;
        let home = tempfile::tempdir().unwrap();
        let missing = ProjectSourceContext::load_in(&db, home.path(), "absent").await;
        assert!(missing.err().unwrap().contains("not found"));

        insert_project(&db, "bookmark", "", None).await;
        let unregistered = ProjectSourceContext::load_in(&db, home.path(), "bookmark").await;
        assert!(unregistered.err().unwrap().contains("no checkout"));
    }

    #[tokio::test]
    async fn the_column_refuses_values_outside_the_known_sources() {
        let db = migrated_db().await;
        let refused = db
            .execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, repository_id,
                    context, docs_enabled, default_branch, next_issue_number, created_at,
                    updated_at, is_workspace, config_source)
                 VALUES ('odd', 'default', 'odd', 'odd', '/tmp', 'odd', '', 1, 'main', 1, 0, 0, 0,
                         'remote')",
                (),
            )
            .await;
        assert!(refused.is_err());
        assert!(ConfigSourceKind::parse("remote").is_err());
        assert!(ConfigSourceKind::parse("").is_err());
        for kind in [ConfigSourceKind::InTree, ConfigSourceKind::Workspace] {
            assert_eq!(ConfigSourceKind::parse(kind.as_str()), Ok(kind));
        }
    }
}
