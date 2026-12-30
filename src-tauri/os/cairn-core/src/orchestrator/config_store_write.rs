use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::identity::PrincipalRef;
use cairn_config::library::{LibraryRoots, ProjectLayer, ProjectTrust};

use cairn_core_base::library_roots;
use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect, WorkspaceSnapshot};
use cairn_core_base::project_source_context::ProjectSourceContext;

use super::Orchestrator;

#[allow(clippy::large_enum_variant)]
pub(crate) enum ProjectWrite {
    InTree(LibraryRoots),
    Store(StoreStaging),
    Operator { roots: LibraryRoots },
}

impl ProjectWrite {
    pub(crate) fn roots(&self) -> &LibraryRoots {
        match self {
            Self::InTree(roots) => roots,
            Self::Store(staging) => staging.roots(),
            Self::Operator { roots, .. } => roots,
        }
    }

    pub(crate) fn reviewed_checkout(&self) -> Option<&Path> {
        match self {
            Self::InTree(roots) => roots.project.as_ref().map(|project| project.path.as_path()),
            Self::Store(_) | Self::Operator { .. } => None,
        }
    }

    pub(crate) fn is_operator_save(&self) -> bool {
        matches!(self, Self::Operator { .. })
    }
}

impl Orchestrator {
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
        if let Some((_, error)) = &roots.unavailable_project {
            return Err(error.clone());
        }
        if let Some((roots, _)) = cairn_core_base::operator_save::staged_roots(&ctx, roots.clone())?
        {
            return Ok(ProjectWrite::Operator { roots });
        }
        if roots.recorded_project.is_some() {
            return Err("The recorded project library is read-only outside an attributed Settings save. Edit the project definition on a branch and land the change.".to_string());
        }
        Ok(ProjectWrite::InTree(roots))
    }
}

pub(crate) struct StoreStaging {
    snapshot: WorkspaceSnapshot,
    principal: PrincipalRef,
    dir: tempfile::TempDir,
    roots: LibraryRoots,
}

fn unattributed(project_key: &str) -> String {
    format!(
        "Changing project {project_key}'s workspace-held config needs an authenticated caller to author the commit; no project config was changed."
    )
}

impl StoreStaging {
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
            pinned: false,
        });
        Ok(Some(Self {
            snapshot,
            principal,
            dir,
            roots,
        }))
    }

    pub(crate) fn roots(&self) -> &LibraryRoots {
        &self.roots
    }

    fn definitions_root(&self) -> PathBuf {
        cairn_config::project_source::library_dir(self.dir.path())
    }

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

    pub(crate) fn commit(self, orch: &Orchestrator, message: &str) -> Result<bool, String> {
        let effects = self.effects()?;
        let project_id = self.snapshot.project_id();
        let publication = ProjectConfigStore::open(&orch.config_dir, project_id)?
            .publish_file_effects(&self.snapshot, &self.principal, message, effects)?;
        let changed = publication.changed();
        if changed {
            cairn_checks::main_cadence::config_publication::published(
                &orch.checks_host(),
                project_id,
                &publication.before,
                publication.after.sha(),
            );
        }
        Ok(changed)
    }
}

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
