//! A project's default branch is a declared-base relationship.
//!
//! A job that records no base of its own advances against the project default,
//! so changing the default changes that job's effective base. Every writer of
//! the default therefore holds the project's jj store guard, the same guard that
//! base preparation and publication hold while they read the relationship and
//! install against it. A default change can then land only before an installer
//! reads the relationship or after it publishes, never between the two.
//!
//! The default lives in two places: the checkout's `.cairn/config.yaml`
//! `defaultBranch`, which wins, and `projects.default_branch`. Writers keep the
//! column equal to the effective default
//! ([`crate::config::project_settings::effective_default_branch`]), so readers of
//! the bare column agree with readers that consult the config.
//!
//! Lock order: store guard, then the settings-file lock taken inside
//! [`mutate_project_settings`], then a short SQL-only transaction. A busy store
//! refuses the whole change before the file or the row is touched.

use std::path::Path;
use std::time::Duration;

use crate::config::project_settings::{
    load_project_settings_strict, prepare_project_settings, rebase_project_settings,
    PreparedProjectSettings, ProjectConfigError, ProjectSettingsFile, SettingsRebaseError,
};
use cairn_config::project_source::ProjectConfigSource;
use cairn_core_base::project_config_store::{
    concurrent_change_refusal, ProjectConfigStore, StoreEffect, WorkspaceSnapshot,
};

const SETTINGS_FILE: &str = "config.yaml";
use crate::config::project_source_context::ProjectSourceContext;
use crate::orchestrator::{JjStoreGuard, Orchestrator, StoreLockClass};
use cairn_common::identity::PrincipalRef;
use cairn_core_base::storage::LocalDb;

/// How the config file's `defaultBranch` follows a default change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigDefault {
    /// Declare the new default in the config file.
    Declare,
    /// Rewrite `defaultBranch` only where the file already declares one. The
    /// column alone would otherwise change while the declaration still won.
    FollowIfDeclared,
}

/// A requested change of a project's default branch.
#[derive(Clone, Copy, Debug)]
pub struct DefaultBranchChange<'a> {
    pub branch: &'a str,
    pub config: ConfigDefault,
}

/// The store guard a default change runs under: lent by a caller that already
/// holds this project's guard, or acquired for the change.
enum StoreWitness<'a> {
    Lent(&'a JjStoreGuard),
    Owned(JjStoreGuard),
}

impl StoreWitness<'_> {
    fn guard(&self) -> &JjStoreGuard {
        match self {
            StoreWitness::Lent(guard) => guard,
            StoreWitness::Owned(guard) => guard,
        }
    }
}

/// Reuse `held` when it guards this project's store: the lock is not
/// reentrant, so a write batch that already holds it must lend it. A guard on
/// another store does not cover this one, and the bounded acquisition keeps a
/// cross-store wait a refusal rather than a deadlock.
async fn store_witness<'a>(
    orch: &Orchestrator,
    repo_path: &Path,
    held: Option<&'a JjStoreGuard>,
    timeout: Duration,
) -> Result<StoreWitness<'a>, String> {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    if let Some(guard) = held.filter(|guard| guard.covers(&store)) {
        return Ok(StoreWitness::Lent(guard));
    }
    let guard = crate::orchestrator::acquire_store_lock(
        orch,
        Some(&store),
        StoreLockClass::Foreground,
        "project default-branch change",
        timeout,
    )
    .await?;
    Ok(StoreWitness::Owned(
        guard.expect("a named store always yields a guard"),
    ))
}

/// Mutate a project's settings file and, when `default_branch` is set, change
/// its default under the store guard: the file first, then the row.
///
/// `held` is the guard the caller already holds, if any; a write batch passes
/// the guard it holds for its own store. Settings changes that leave the
/// default alone take no guard.
#[allow(clippy::too_many_arguments)]
pub async fn write_project_settings<T>(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    default_branch: Option<DefaultBranchChange<'_>>,
    held: Option<&JjStoreGuard>,
    principal: Option<&PrincipalRef>,
    mutate: impl FnOnce(&mut ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, String> {
    write_project_settings_within(
        orch,
        db,
        project_id,
        repo_path,
        default_branch,
        held,
        principal,
        crate::orchestrator::STORE_LOCK_TIMEOUT,
        mutate,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn write_project_settings_within<T>(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    repo_path: &Path,
    default_branch: Option<DefaultBranchChange<'_>>,
    held: Option<&JjStoreGuard>,
    principal: Option<&PrincipalRef>,
    timeout: Duration,
    mutate: impl FnOnce(&mut ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, String> {
    let context = ProjectSourceContext::load_in(db, &orch.config_dir, project_id).await?;
    // The operator's save of a checkout project records a new default only
    // once the save stands, so a refused save leaves the column as it was.
    let operator_save = context.workspace.is_none() && crate::config::operator_save::in_scope();
    let witness = match default_branch {
        Some(_) if !operator_save => Some(store_witness(orch, repo_path, held, timeout).await?),
        _ => None,
    };
    let change_settings = |config: &mut ProjectSettingsFile| {
        let output = mutate(config)?;
        if let Some(change) = default_branch {
            if change.config == ConfigDefault::Declare || config.default_branch.is_some() {
                config.default_branch = Some(change.branch.to_string());
            }
        }
        Ok(output)
    };
    let (output, declared) = if context.workspace.is_some() {
        let prepared = prepare_project_settings(&context.source(), change_settings)
            .map_err(|error| error.to_string())?;
        let (output, published) = publish_settings(
            orch,
            &context,
            principal.ok_or("Workspace settings write requires an authenticated principal")?,
            prepared,
        )?;
        (output, published_settings(&published)?.default_branch)
    } else {
        let output =
            crate::config::operator_save::mutate_in_tree_settings(&context, change_settings)?;
        (output, None)
    };
    if let Some(change) = default_branch.filter(|_| operator_save) {
        let (orch, repo, id, branch) = (
            orch.clone(),
            repo_path.to_path_buf(),
            project_id.to_string(),
            change.branch.to_string(),
        );
        let record = async move {
            let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &id)
                .await
                .map_err(|error| error.to_string())?;
            let witness = store_witness(&orch, &repo, None, timeout).await?;
            crate::projects::crud::set_default_branch_db(&db, witness.guard(), &id, &branch)
                .await
                .map(|()| None)
                .map_err(|error| error.to_string())
        };
        if let Err(record) =
            crate::config::operator_save::defer("record the new default branch", record)
        {
            record.await?;
        }
    }
    if let (Some(change), Some(witness)) = (default_branch, witness.as_ref()) {
        // The edit may have been carried onto a store where a concurrent edit
        // declared the default; the column follows what was published.
        crate::projects::crud::set_default_branch_db(
            db,
            witness.guard(),
            project_id,
            declared.as_deref().unwrap_or(change.branch),
        )
        .await
        .map_err(|error| format!("Settings were persisted, but default-branch database synchronization failed: {error}"))?;
    }
    Ok(output)
}

/// Publish already-validated settings bytes prepared from the context's
/// pinned snapshot. When another publication moved the store first, the edit
/// is carried onto the new HEAD key by key, so a concurrent edit to other keys
/// is kept; a key both edits changed differently is refused, naming it, and
/// nothing is published.
pub fn publish_workspace_settings<T>(
    orch: &Orchestrator,
    context: &ProjectSourceContext,
    principal: &PrincipalRef,
    prepared: PreparedProjectSettings<T>,
) -> Result<T, String> {
    publish_settings(orch, context, principal, prepared).map(|(output, _)| output)
}

/// [`publish_workspace_settings`], also returning the snapshot it published
/// (or confirmed, for an edit that changed nothing), which dependent side
/// effects such as default-branch synchronization read.
fn publish_settings<T>(
    orch: &Orchestrator,
    context: &ProjectSourceContext,
    principal: &PrincipalRef,
    prepared: PreparedProjectSettings<T>,
) -> Result<(T, WorkspaceSnapshot), String> {
    let planned = context
        .workspace
        .as_ref()
        .ok_or("expected Workspace settings source")?;
    let ours = prepared.bytes;
    let effects = ours
        .iter()
        .map(|bytes| StoreEffect::Write {
            path: SETTINGS_FILE.into(),
            bytes: bytes.clone(),
        })
        .collect();
    let publication = ProjectConfigStore::open(&orch.config_dir, &context.project_id)?
        .publish_replanning(
            planned,
            principal,
            "Update project settings",
            effects,
            |planned, head| {
                // An edit that changed nothing stays a no-op on any HEAD.
                let Some(ours) = ours.as_deref() else {
                    return Ok(Vec::new());
                };
                match rebase_project_settings(
                    &head.definitions_root().join(SETTINGS_FILE),
                    planned.file(SETTINGS_FILE)?.as_deref(),
                    ours,
                    head.file(SETTINGS_FILE)?.as_deref(),
                ) {
                    Ok(Some(bytes)) => Ok(vec![StoreEffect::Write {
                        path: SETTINGS_FILE.into(),
                        bytes,
                    }]),
                    Ok(None) => Ok(Vec::new()),
                    Err(SettingsRebaseError::Conflict(keys)) => Err(concurrent_change_refusal(
                        &keys.iter().map(String::as_str).collect::<Vec<_>>(),
                        head,
                    )),
                    Err(SettingsRebaseError::Invalid(error)) => Err(error.to_string()),
                }
            },
        )?;
    if publication.changed() {
        crate::execution::checks_main::config_publication::published(
            orch,
            &context.project_id,
            &publication.before,
            publication.after.sha(),
        );
        // A secret-slot card binds the MCP server configuration it shows.
        crate::operator_requests::republish::signal(
            crate::operator_requests::republish::FactsInput::SecretSlots,
        );
        let _ = orch.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type":"project_settings", "project_id":context.project_id}),
        );
    }
    Ok((prepared.output, publication.after))
}

/// The settings `snapshot` holds; an absent file declares nothing.
fn published_settings(snapshot: &WorkspaceSnapshot) -> Result<ProjectSettingsFile, String> {
    match load_project_settings_strict(&ProjectConfigSource::Workspace { snapshot }) {
        Ok((settings, _)) => Ok(settings),
        Err(ProjectConfigError::Missing { .. }) => Ok(ProjectSettingsFile::default()),
        Err(error) => Err(error.to_string()),
    }
}

/// A Workspace document patch and its effective default are synchronized under
/// the same code-store guard used by ordinary default changes.
pub async fn write_workspace_settings_document<T>(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &ProjectSourceContext,
    principal: &PrincipalRef,
    held: Option<&JjStoreGuard>,
    changes_default: bool,
    prepare: impl FnOnce() -> Result<PreparedProjectSettings<T>, String>,
) -> Result<T, String> {
    let witness = if changes_default {
        Some(
            store_witness(
                orch,
                &context.checkout,
                held,
                crate::orchestrator::STORE_LOCK_TIMEOUT,
            )
            .await?,
        )
    } else {
        None
    };
    let prepared = prepare()?;
    let (output, published) = publish_settings(orch, context, principal, prepared)?;
    if let Some(witness) = witness {
        let stored = cairn_core_base::projects::crud::get_db(db, &context.project_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("project no longer exists")?
            .default_branch;
        let branch = crate::config::project_settings::resolve_default_branch(
            &published_settings(&published)?,
            stored.as_deref(),
        );
        crate::projects::crud::set_default_branch_db(db, witness.guard(), &context.project_id, &branch).await
            .map_err(|error| format!("Settings were committed, but default-branch database synchronization failed: {error}"))?;
    }
    Ok(output)
}

#[cfg(test)]
#[path = "default_branch_tests.rs"]
mod tests;

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use crate::config::project_settings::load_project_settings_read_only;
    use cairn_core_base::db::DbState;

    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::path::PathBuf;
    use std::sync::Arc;

    pub struct Fixture {
        pub orch: Orchestrator,
        pub repo: PathBuf,
        pub _root: tempfile::TempDir,
    }

    impl Fixture {
        pub fn store(&self) -> PathBuf {
            cairn_core_base::jj::project_store_dir(&self.orch.config_dir, &self.repo)
        }

        pub async fn stored_default(&self) -> Option<String> {
            cairn_core_base::projects::crud::get_db(&self.orch.db.local, "p")
                .await
                .unwrap()
                .unwrap()
                .default_branch
        }

        pub fn declared_default(&self) -> Option<String> {
            load_project_settings_read_only(
                &cairn_config::project_source::ProjectConfigSource::InTree {
                    checkout: &self.repo,
                },
            )
            .default_branch
        }
    }

    pub fn git(args: &[&str], dir: &Path) {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    /// A project `p` (key `demo`) whose checkout is a fresh git repository and
    /// whose stored default is `main`.
    pub async fn fixture() -> Fixture {
        fixture_with_versioning(true).await
    }

    /// An unversioned project for exercising direct settings transitions.
    pub async fn unversioned_fixture() -> Fixture {
        fixture_with_versioning(false).await
    }

    async fn fixture_with_versioning(versioned: bool) -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        if versioned {
            git(&["init", "-q", "-b", "main"], &repo);
            git(&["config", "user.email", "t@e.com"], &repo);
            git(&["config", "user.name", "T"], &repo);
        }
        let config_dir = root.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let db =
            cairn_core_base::storage::LocalDb::open_migrated_for_test(root.path().join("cairn.db"))
                .await
                .unwrap();
        let repo_path = repo.to_string_lossy().into_owned();
        db.execute(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('p', 'w', 'Demo', 'demo', ?1, 'main', 1, 1)",
            (repo_path.as_str(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&db, "p").await;
        let search = Arc::new(SearchIndex::open_or_create(root.path().join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(db), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build();
        Fixture {
            orch,
            repo,
            _root: root,
        }
    }
}
