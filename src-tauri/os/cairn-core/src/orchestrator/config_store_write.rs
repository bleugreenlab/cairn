//! Library writes into a project whose definitions live in Cairn's project
//! config store.
//!
//! A Workspace project's library layer is a committed, immutable view, so a
//! library edit never writes into it. The edit instead runs through the
//! resource's own save, delete and copy code against a private staging copy of
//! the snapshot the project's source context pinned. The staged tree is then
//! diffed against that snapshot, and the complete difference (every file of a
//! skill package, binary assets included) commits as one store transaction
//! authored by the authenticated caller. A missing principal is refused before
//! anything is staged. When another edit published first, the staged files
//! carry onto the new HEAD unless that edit changed one of them too, which is
//! refused naming the file; a refusal, an invalid path or a failed commit
//! leaves the store's HEAD where it was.
//!
//! The staging directory is laid out like a checkout: its `.cairn` directory
//! holds the store root's contents. Helpers that still take a project path and
//! append `.cairn` (skill package installs) therefore land in staging too.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::identity::PrincipalRef;
use cairn_config::library::{LibraryRoots, ProjectLayer, ProjectTrust};

use crate::config::library_roots;
use crate::config::project_source_context::ProjectSourceContext;
use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect, WorkspaceSnapshot};

use super::Orchestrator;

/// Where a write into a project's library layer lands.
#[allow(clippy::large_enum_variant)]
pub(crate) enum ProjectWrite {
    /// The checkout's `.cairn`, which only a reviewed branch may change.
    InTree(LibraryRoots),
    /// The project's config store, changed by one attributed transaction.
    Store(StoreStaging),
    /// The checkout's `.cairn` during the operator's own Settings save:
    /// written into the save's staged copy, which the save then lands or
    /// commits (`crate::config::operator_save`).
    Operator {
        roots: LibraryRoots,
        staged_checkout: PathBuf,
    },
}

impl ProjectWrite {
    /// The roots the write resolves and saves through.
    pub(crate) fn roots(&self) -> &LibraryRoots {
        match self {
            Self::InTree(roots) => roots,
            Self::Store(staging) => staging.roots(),
            Self::Operator { roots, .. } => roots,
        }
    }

    /// The checkout the reviewed-branch refusal guards. A store write has
    /// none: its review is the attributed commit itself. Nor has the
    /// operator's own save: he is the reviewer.
    pub(crate) fn reviewed_checkout(&self) -> Option<&Path> {
        match self {
            Self::InTree(roots) => roots.project.as_ref().map(|project| project.path.as_path()),
            Self::Store(_) | Self::Operator { .. } => None,
        }
    }

    /// Whether the write goes into an operator save's staged copy, which the
    /// save commits itself once the writer returns.
    pub(crate) fn is_operator_save(&self) -> bool {
        matches!(self, Self::Operator { .. })
    }

    /// A checkout-shaped path for helpers that still append `.cairn` to a
    /// project path: the checkout in tree, the staging copy for a store.
    pub(crate) fn project_path(&self) -> Option<&Path> {
        match self {
            Self::InTree(roots) => roots.project.as_ref().map(|project| project.path.as_path()),
            Self::Store(staging) => Some(staging.project_path()),
            Self::Operator {
                staged_checkout, ..
            } => Some(staged_checkout.as_path()),
        }
    }
}

impl Orchestrator {
    /// Plan a write into `project_id`'s library layer through its selected
    /// source. A Workspace project's write is staged for one store transaction
    /// authored by `principal`, and refused when there is none.
    pub(crate) fn project_write(
        &self,
        project_id: &str,
        principal: Option<&PrincipalRef>,
    ) -> Result<ProjectWrite, String> {
        let ctx = self.project_source_context(project_id)?;
        if let Some(staging) = StoreStaging::begin(&self.config_dir, &ctx, principal)? {
            return Ok(ProjectWrite::Store(staging));
        }
        let roots = library_roots::roots(&self.config_dir, Some(&ctx));
        Ok(
            match crate::config::operator_save::staged_roots(&ctx, roots.clone())? {
                Some((roots, staged_checkout)) => ProjectWrite::Operator {
                    roots,
                    staged_checkout,
                },
                None => ProjectWrite::InTree(roots),
            },
        )
    }
}

/// One planned write into a Workspace project's store.
pub(crate) struct StoreStaging {
    snapshot: WorkspaceSnapshot,
    principal: PrincipalRef,
    dir: tempfile::TempDir,
    roots: LibraryRoots,
}

/// The refusal for a store write nobody authenticated is answerable for.
fn unattributed(project_key: &str) -> String {
    format!(
        "Changing project {project_key}'s workspace-held config needs an authenticated caller to author the commit; no project config was changed."
    )
}

impl StoreStaging {
    /// Stage a write into `ctx`'s project, or `None` when the project keeps its
    /// definitions in its checkout. `config_dir` is the workspace layer the
    /// staged roots still resolve inherited definitions through.
    pub(crate) fn begin(
        config_dir: &Path,
        ctx: &ProjectSourceContext,
        principal: Option<&PrincipalRef>,
    ) -> Result<Option<Self>, String> {
        let Some(snapshot) = ctx.workspace.clone() else {
            return Ok(None);
        };
        let principal = principal
            .cloned()
            .ok_or_else(|| unattributed(&ctx.project_key))?;
        let dir = tempfile::Builder::new()
            .prefix("cairn-config-staging-")
            .tempdir()
            .map_err(|e| format!("stage project config write: {e}"))?;
        let root = cairn_config::project_source::library_dir(dir.path());
        std::fs::create_dir_all(&root).map_err(|e| format!("stage project config write: {e}"))?;
        for (path, bytes) in snapshot.files() {
            let target = root.join(path);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("stage project config write: {e}"))?;
            }
            std::fs::write(&target, bytes)
                .map_err(|e| format!("stage project config write: {e}"))?;
        }
        let roots = LibraryRoots::workspace(config_dir).with_project(ProjectLayer {
            key: ctx.project_key.clone(),
            path: ctx.checkout.clone(),
            definitions_root: root,
            trust: ProjectTrust::Trusted,
            // A private staging copy, not a committed view.
            pinned: false,
        });
        Ok(Some(Self {
            snapshot,
            principal,
            dir,
            roots,
        }))
    }

    /// The roots a staged edit reads and writes through: the real workspace
    /// and packs, with the project layer at the staging copy.
    pub(crate) fn roots(&self) -> &LibraryRoots {
        &self.roots
    }

    /// A checkout-shaped path whose `.cairn` is the staging copy.
    pub(crate) fn project_path(&self) -> &Path {
        self.dir.path()
    }

    fn definitions_root(&self) -> PathBuf {
        cairn_config::project_source::library_dir(self.dir.path())
    }

    /// What the staged tree changes relative to the pinned snapshot.
    fn effects(&self) -> Result<Vec<StoreEffect>, String> {
        let root = self.definitions_root();
        let mut staged = BTreeMap::new();
        collect(&root, &root, &mut staged)?;
        let before = self.snapshot.files();
        let mut effects: Vec<StoreEffect> = before
            .keys()
            .filter(|path| !staged.contains_key(*path))
            .map(|path| StoreEffect::Delete { path: path.clone() })
            .collect();
        effects.extend(
            staged
                .into_iter()
                .filter(|(path, bytes)| before.get(path) != Some(bytes))
                .map(|(path, bytes)| StoreEffect::Write { path, bytes }),
        );
        Ok(effects)
    }

    /// Commit everything staged as one transaction planned on the pinned
    /// snapshot and tell the project's consumers. Returns whether the store
    /// changed; an edit that changed nothing makes no commit.
    pub(crate) fn commit(self, orch: &Orchestrator, message: &str) -> Result<bool, String> {
        let effects = self.effects()?;
        let project_id = self.snapshot.project_id();
        let publication = ProjectConfigStore::open(&orch.config_dir, project_id)?
            .publish_file_effects(&self.snapshot, &self.principal, message, effects)?;
        let changed = publication.changed();
        if changed {
            crate::execution::checks_main::config_publication::published(
                orch,
                project_id,
                &publication.before,
                publication.after.sha(),
            );
        }
        Ok(changed)
    }
}

/// Every regular file under `dir`, keyed by its `/`-separated path from
/// `root`. A symlink or special file is refused rather than followed.
fn collect(root: &Path, dir: &Path, files: &mut BTreeMap<String, Vec<u8>>) -> Result<(), String> {
    for entry in std::fs::read_dir(dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        let path = entry.path();
        if kind.is_dir() {
            collect(root, &path, files)?;
        } else if kind.is_file() {
            let relative = path
                .strip_prefix(root)
                .map_err(|e| e.to_string())?
                .to_string_lossy()
                .replace('\\', "/");
            files.insert(relative, std::fs::read(&path).map_err(|e| e.to_string())?);
        } else {
            return Err(format!(
                "a project config edit staged a symlink or special file: {}",
                path.display()
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "project_write_guard_tests.rs"]
mod project_write_guard_tests;
