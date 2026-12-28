use std::path::{Path, PathBuf};

use cairn_config::project_settings::{
    filter_project_settings, load_execution_project_policy_bytes, load_project_settings_bytes,
    ExecutionProjectPolicy, ProjectConfigError, ProjectConfigMigration, ProjectSettingsFile,
};
use cairn_config::project_source::{
    self, ConfigRevision, ConfigSourceKind, ProjectConfigSource, Resolved,
};
use cairn_core_base::jj;
use cairn_workflow::advancement::{ProjectDefaultBranchRow, ProjectDefaultBranches};

use cairn_core_base::project_config_store::{ProjectConfigStore, WorkspaceSnapshot};
use cairn_core_base::storage::{LocalDb, RowExt};

enum LiveAuthority<'a> {
    Checkout(&'a Path),
    RecordedOrigin { checkout: &'a Path, branch: String },
    Workspace(&'a WorkspaceSnapshot),
}

pub struct LiveProjectConfig<'a> {
    authority: LiveAuthority<'a>,
    resolved: Resolved,
}

impl LiveProjectConfig<'_> {
    pub fn resolved(&self) -> &Resolved {
        &self.resolved
    }

    pub fn origin_branch(&self) -> Option<&str> {
        match &self.authority {
            LiveAuthority::RecordedOrigin { branch, .. } => Some(branch),
            LiveAuthority::Checkout(_) | LiveAuthority::Workspace(_) => None,
        }
    }

    pub fn checkout_differs(&self) -> bool {
        match &self.authority {
            LiveAuthority::RecordedOrigin { checkout, .. } => {
                super::checkout_fs::read(checkout, project_source::CONFIG_REL_PATH)
                    .map_or(true, |bytes| bytes != self.resolved.bytes)
            }
            LiveAuthority::Checkout(_) | LiveAuthority::Workspace(_) => false,
        }
    }

    fn source_identity(&self) -> ProjectConfigSource<'_> {
        match &self.authority {
            LiveAuthority::Checkout(checkout) | LiveAuthority::RecordedOrigin { checkout, .. } => {
                ProjectConfigSource::InTree { checkout }
            }
            LiveAuthority::Workspace(snapshot) => ProjectConfigSource::Workspace {
                snapshot: *snapshot,
            },
        }
    }

    pub fn settings_strict(
        &self,
    ) -> Result<(ProjectSettingsFile, ProjectConfigMigration), ProjectConfigError> {
        let mut path = cairn_config::project_settings::source_config_path(&self.source_identity());
        if let (Some(branch), ConfigRevision::InTreeCommit(commit)) =
            (self.origin_branch(), &self.resolved.governing)
        {
            path = PathBuf::from(format!("{} ({branch}@origin, {commit})", path.display()));
        }
        load_project_settings_bytes(&path, self.resolved.bytes.as_deref())
    }

    pub fn settings(&self) -> Result<ProjectSettingsFile, String> {
        match self.settings_strict() {
            Ok((settings, _)) => Ok(settings),
            Err(ProjectConfigError::Missing { .. }) => Ok(ProjectSettingsFile::default()),
            Err(error) => Err(error.to_string()),
        }
    }

    pub fn settings_in_force(&self) -> Result<ProjectSettingsFile, String> {
        self.settings()
            .map(|settings| filter_project_settings(&self.source_identity(), settings))
    }

    pub fn execution_policy(&self) -> Result<ExecutionProjectPolicy, String> {
        match &self.authority {
            LiveAuthority::RecordedOrigin { .. } => {
                let settings = self.settings_in_force()?;
                Ok(ExecutionProjectPolicy {
                    populate: settings.populate_config(),
                    setup_commands: settings.setup_commands.unwrap_or_default(),
                    requires: settings.requires.unwrap_or_default(),
                })
            }
            LiveAuthority::Checkout(_) | LiveAuthority::Workspace(_) => {
                load_execution_project_policy_bytes(
                    &self.source_identity(),
                    self.resolved.bytes.as_deref(),
                )
            }
        }
    }
}

fn in_tree_has_origin(checkout: &Path, store: &Path) -> Result<bool, String> {
    if jj::is_jj_dir(store) {
        jj::backing_has_origin(store).map_err(|error| format!("{error}; finish project setup"))
    } else if checkout
        .join(".git")
        .try_exists()
        .map_err(|error| error.to_string())?
    {
        jj::checkout_has_origin(checkout)
    } else {
        Ok(false)
    }
}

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

    pub fn has_origin(&self, home: &Path) -> Result<bool, String> {
        Ok(!self.is_workspace()
            && in_tree_has_origin(&self.checkout, &jj::project_store_dir(home, &self.checkout))?)
    }

    pub fn effective_live_default_branch(&self, home: &Path) -> Result<String, String> {
        if self.has_origin(home)? {
            Ok(self.stored_default_branch())
        } else {
            Ok(self.effective_default_branch())
        }
    }

    pub fn stored_default_branch(&self) -> String {
        super::project_settings::effective_default_branch(
            None,
            self.stored_default_branch.as_deref(),
        )
    }

    pub fn recorded_origin_config(
        &self,
        home: &Path,
        branch: &str,
    ) -> Result<LiveProjectConfig<'_>, String> {
        let coordinate = format!("project {}: {branch}@origin", self.project_key);
        let store = jj::project_store_dir(home, &self.checkout);
        if self.is_workspace() {
            return Err(format!(
                "{coordinate}: this project uses workspace configuration"
            ));
        }
        if !jj::is_jj_dir(&store) {
            return Err(format!(
                "{coordinate}: recorded store unavailable; finish project setup"
            ));
        }
        let base = jj::recorded_default_base(&store, branch).map_err(|error| {
            format!("{coordinate}: {error}; push and record the project default branch")
        })?;
        if !base.origin_authority {
            return Err(format!("{coordinate}: the store has no origin authority"));
        }
        let bytes = jj::ObjectReader::open(&store)
            .and_then(|reader| {
                reader.read_regular_commit_file(&base.commit, project_source::CONFIG_REL_PATH)
            })
            .map_err(|error| {
                format!(
                    "{coordinate} at {}: cannot read {}: {error}",
                    base.commit,
                    project_source::CONFIG_REL_PATH
                )
            })?;
        Ok(LiveProjectConfig {
            authority: LiveAuthority::RecordedOrigin {
                checkout: &self.checkout,
                branch: branch.to_owned(),
            },
            resolved: Resolved {
                bytes,
                governing: ConfigRevision::InTreeCommit(base.commit),
            },
        })
    }

    pub fn live_config(&self, home: &Path) -> Result<LiveProjectConfig<'_>, String> {
        let authority = match &self.workspace {
            Some(snapshot) => LiveAuthority::Workspace(snapshot),
            None if self.has_origin(home)? => {
                return self.recorded_origin_config(home, &self.stored_default_branch());
            }
            None => LiveAuthority::Checkout(&self.checkout),
        };
        let resolved = project_source::resolve(&self.source(), project_source::Revision::Live)
            .map_err(|error| {
                format!(
                    "project {}: cannot read config.yaml: {error}",
                    self.project_key
                )
            })?;
        Ok(LiveProjectConfig {
            authority,
            resolved,
        })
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
        let mut context = ProjectSourceContext::from_row(
            &self.home,
            project.project_id,
            project.project_key.to_string(),
            project.checkout.to_string(),
            project.config_source,
        )
        .await?;
        context.stored_default_branch = project.stored_default_branch.map(str::to_owned);
        context.effective_live_default_branch(&self.home)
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
    async fn recorded_origin_policy_is_strict_and_never_reads_the_checkout() {
        use crate::config::dev_commands::{live_terminal_commands, resolve_carveouts};
        use crate::fleet::RequirementsFleetInternal;
        use crate::node_scratch::owner::ceiling_bytes;
        use cairn_common::executor_protocol::ProjectCapability::GithubCredential;
        use cairn_config::library::{trust, ProjectTrust};

        let Some(jj_bin) = jj::testing::jj_bin() else {
            return;
        };
        fn git(repo: &Path, args: &[&str]) -> String {
            let output = std::process::Command::new("git")
                .current_dir(repo)
                .args([
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.test",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{args:?}: {output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        }
        let temp = tempfile::tempdir().unwrap();
        let orch = crate::authorization::permission::testing::test_orchestrator().await;
        let home = orch.config_dir.clone();
        let repo = temp.path().join("checkout");
        let origin = temp.path().join("origin");
        let publisher = temp.path().join("publisher");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        std::fs::create_dir(repo.join(".cairn")).unwrap();
        let checkout_config = project_source::live_config_path(&repo);
        std::fs::write(
            &checkout_config,
            "defaultBranch: planted\nsetupCommands: [checkout]\n",
        )
        .unwrap();
        git(&repo, &["add", ".cairn"]);
        git(&repo, &["commit", "-qm", "initial"]);
        insert_project(&orch.db.local, "fixture", repo.to_str().unwrap(), None).await;
        let requirements = || {
            orch.fleet
                .project_requirements_at(&orch.db.local, &home, "fixture", &repo)
        };
        let mut context = ProjectSourceContext {
            project_id: "fixture".into(),
            project_key: "fixture".into(),
            checkout: repo.clone(),
            workspace: None,
            stored_default_branch: None,
        };
        assert_eq!(
            context.effective_live_default_branch(&home).unwrap(),
            "planted"
        );
        assert_eq!(
            context.live_config(&home).unwrap().resolved().governing,
            ConfigRevision::InTreeCheckout
        );

        git(
            &repo,
            &["clone", "-q", "--bare", ".", origin.to_str().unwrap()],
        );
        git(
            &repo,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        git(
            &repo,
            &[
                "clone",
                "-q",
                origin.to_str().unwrap(),
                publisher.to_str().unwrap(),
            ],
        );
        assert_eq!(
            context.effective_live_default_branch(&home).unwrap(),
            "main"
        );
        let error = context.live_config(&home).err().unwrap();
        assert!(
            error.contains("main@origin") && error.contains("finish project setup"),
            "{error}"
        );
        git(&repo, &["switch", "-qc", "feature"]);
        std::fs::write(&checkout_config, "setupCommands: [staged]\n").unwrap();
        git(&repo, &["add", ".cairn"]);
        let dirty = "setupCommands: [dirty]\nterminalCommands: [{name: dev, command: checkout-dev}]\nscratch: {ceilingMiB: 91}\n";
        std::fs::write(&checkout_config, dirty).unwrap();
        let head = git(&repo, &["rev-parse", "HEAD"]);
        let index = git(&repo, &["ls-files", "--stage"]);
        let status = git(&repo, &["status", "--porcelain"]);

        let jj = jj::environment_with_binary(jj_bin, &home);
        let store = jj::project_store_dir(&home, &repo);
        jj::ensure_project_store_with_default(&jj, &store, &repo, Some("main")).unwrap();
        context.stored_default_branch = Some("unrecorded".into());
        assert_eq!(
            context.effective_live_default_branch(&home).unwrap(),
            "unrecorded"
        );
        let error = context.live_config(&home).err().unwrap();
        assert!(
            error.contains("unrecorded@origin") && error.contains("push and record"),
            "{error}"
        );
        context.stored_default_branch = Some("main".into());

        let observe = || {
            git(&publisher, &["add", ".cairn"]);
            git(&publisher, &["commit", "-qm", "origin config"]);
            git(&publisher, &["push", "-q", "origin", "main"]);
            let commit = jj::fetch_origin_observation(&store, "main")
                .unwrap()
                .unwrap();
            jj::record_default_origin_observation(&jj, &store, "main", &commit).unwrap();
            assert_eq!(commit, git(&publisher, &["rev-parse", "HEAD"]));
            commit
        };

        let origin_config = project_source::live_config_path(&publisher);
        let valid = b"# preserve these bytes\nsetupCommands: [origin]\ndefaultBranch: another\nrequires: [github-credential]\nterminalCommands: [{name: dev, command: origin-dev}]\nscratch: {ceilingMiB: 87}\n\n";
        std::fs::write(&origin_config, valid).unwrap();
        let commit = observe();
        let pinned = context.live_config(&home).unwrap();
        assert_eq!(pinned.origin_branch(), Some("main"));
        assert!(pinned.checkout_differs());
        assert_eq!(
            pinned.resolved().governing,
            ConfigRevision::InTreeCommit(commit)
        );
        assert_eq!(pinned.resolved().bytes.as_deref(), Some(valid.as_slice()));
        assert_eq!(
            context.effective_live_default_branch(&home).unwrap(),
            "main"
        );
        assert_eq!(
            pinned.settings().unwrap().setup_commands.unwrap(),
            ["origin"]
        );
        assert_eq!(
            cairn_config::project_settings::untrusted_checkout(&pinned.source_identity()),
            Some(repo.as_path())
        );
        assert!(pinned.settings_in_force().unwrap().setup_commands.is_none());
        let policy = pinned.execution_policy().unwrap();
        assert!(policy.setup_commands.is_empty());
        assert_eq!(policy.requires, [GithubCredential]);
        assert_eq!(requirements().unwrap().capabilities, [GithubCredential]);
        assert!(live_terminal_commands(&orch, "fixture")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            ceiling_bytes(&orch, "fixture").await.unwrap(),
            87 * 1024 * 1024
        );

        trust::set(&repo, "fixture", ProjectTrust::Trusted);
        let terminals = live_terminal_commands(&orch, "fixture").await;
        trust::remove(&repo);
        let terminals = terminals.unwrap();
        let accepted = ["origin-dev".into(), "checkout-dev".into()];
        assert!(resolve_carveouts("origin-dev", &terminals, &accepted).unconfined);
        assert!(!resolve_carveouts("checkout-dev", &terminals, &accepted).unconfined);

        std::fs::write(&origin_config, b"requires: [unknown-capability]\n").unwrap();
        observe();
        assert!(context
            .live_config(&home)
            .unwrap()
            .execution_policy()
            .is_err());

        std::fs::write(&origin_config, b"setupCommands: [").unwrap();
        observe();
        let broken = context.live_config(&home).unwrap();
        assert!(matches!(
            broken.settings_strict(),
            Err(ProjectConfigError::Parse { .. })
        ));
        assert!(broken
            .settings_in_force()
            .unwrap_err()
            .contains("main@origin"));
        assert!(requirements().unwrap_err().contains("main@origin"));
        let question = crate::execution::checks::CheckPlacementQuestion {
            explicit_executor_name: None,
            selector: None,
            verdict_platforms: Vec::new(),
            cross_verdict_targets: Vec::new(),
            compiles_rust: false,
        };
        let occupancy = |pinned_policy| {
            crate::execution::checks::review_placement_occupancy(
                &orch,
                "fixture",
                repo.to_str().unwrap(),
                pinned_policy,
                &question,
            )
        };
        let refusal = occupancy(None).expect_err("unavailable policy is not measured occupancy");
        assert!(refusal.contains("main@origin"), "{refusal}");
        assert!(occupancy(Some(&policy)).is_ok());
        assert!(live_terminal_commands(&orch, "fixture")
            .await
            .unwrap_err()
            .contains("main@origin"));
        assert!(ceiling_bytes(&orch, "fixture")
            .await
            .unwrap_err()
            .contains("main@origin"));

        std::fs::remove_file(&origin_config).unwrap();
        observe();
        let missing = context.live_config(&home).unwrap();
        assert!(matches!(
            missing.settings_strict(),
            Err(ProjectConfigError::Missing { .. })
        ));
        assert!(missing
            .settings_in_force()
            .unwrap()
            .setup_commands
            .is_none());
        assert_eq!(
            pinned.settings().unwrap().setup_commands.unwrap(),
            ["origin"]
        );
        assert!(requirements().unwrap().capabilities.is_empty());
        assert!(live_terminal_commands(&orch, "fixture")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            ceiling_bytes(&orch, "fixture").await.unwrap(),
            cairn_config::project_settings::DEFAULT_SCRATCH_CEILING_MIB * 1024 * 1024
        );

        #[cfg(unix)]
        {
            std::fs::create_dir_all(origin_config.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink("#", &origin_config).unwrap();
            observe();
            let error = context.live_config(&home).err().unwrap();
            assert!(
                error.contains("main@origin") && error.contains("not a blob"),
                "{error}"
            );
        }
        assert_eq!(git(&repo, &["rev-parse", "HEAD"]), head);
        assert_eq!(git(&repo, &["ls-files", "--stage"]), index);
        assert_eq!(git(&repo, &["status", "--porcelain"]), status);
        assert_eq!(std::fs::read_to_string(checkout_config).unwrap(), dirty);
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
        let live = context.live_config(home.path()).unwrap();
        assert_eq!(live.origin_branch(), None);
        assert_eq!(
            live.resolved().governing.workspace_commit(),
            Some(("stable-id", snapshot.sha()))
        );
        assert!(matches!(
            live.settings_strict(),
            Err(ProjectConfigError::Missing { .. })
        ));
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
