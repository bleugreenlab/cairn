use std::io::Write;
use std::path::PathBuf;

use cairn_common::identity::PrincipalRef;
use cairn_config::allotment::AllotmentEntry;
use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use serde::{Deserialize, Serialize};

use crate::config::addons::{
    self, AddonArtifact, AddonDelegate, AddonFrontmatter, AddonPin, FileAddon,
};
use crate::config::ConfigResult;

use super::config_resource::InvalidConfig;
use super::config_store_write::ProjectWrite;
use super::Orchestrator;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AddonConfig {
    id: String,
    name: String,
    description: String,
    body: String,
    workspace_id: Option<String>,
    project_id: Option<String>,
    origin: Origin,
    pack_id: Option<String>,
    classification: AddonClassification,
    bundles: Vec<String>,
    owner_models: Option<Vec<AllotmentEntry>>,
    delegate: Option<AddonDelegate>,
    artifact: Option<AddonArtifact>,
    authored_owner_models: Option<Vec<AllotmentEntry>>,
    authored_delegate_models: Option<Vec<AllotmentEntry>>,
    owner_models_pinned: bool,
    delegate_models_pinned: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
enum AddonClassification {
    Core,
    Custom,
}

impl AddonConfig {
    fn from_file(file: FileAddon, project_id: Option<&str>) -> Self {
        let is_project = file.origin.is_project();
        let classification = if file.is_core() {
            AddonClassification::Core
        } else {
            AddonClassification::Custom
        };
        Self {
            name: file.name().to_string(),
            id: file.id,
            description: file.frontmatter.description.unwrap_or_default(),
            body: file.body,
            workspace_id: (!is_project).then(|| "default".to_string()),
            project_id: project_id.filter(|_| is_project).map(str::to_string),
            pack_id: file.origin.pack_id().map(str::to_string),
            origin: file.origin,
            classification,
            bundles: file.frontmatter.bundles,
            owner_models: file.frontmatter.models,
            delegate: file.frontmatter.delegate,
            artifact: file.frontmatter.artifact,
            authored_owner_models: file.authored_models.models,
            authored_delegate_models: file.authored_models.delegate_models,
            owner_models_pinned: file.pin.models.is_some(),
            delegate_models_pinned: file.pin.delegate_models.is_some(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateAddonConfig {
    id: String,
    workspace_id: Option<String>,
    project_id: Option<String>,
    frontmatter: AddonFrontmatter,
    body: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateAddonConfig {
    frontmatter: AddonFrontmatter,
    body: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddonModelPins {
    #[serde(default, deserialize_with = "present")]
    models: Option<Option<Vec<AllotmentEntry>>>,
    #[serde(default, deserialize_with = "present")]
    delegate_models: Option<Option<Vec<AllotmentEntry>>>,
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    Option::deserialize(deserializer).map(Some)
}

impl AddonModelPins {
    pub fn validate(&self, roots: &LibraryRoots, id: &str) -> Result<(), String> {
        if self.models.is_none() && self.delegate_models.is_none() {
            return Err("Supply models or delegateModels; use null to reset a pin".into());
        }
        let resolved = addons::resolve_addon(roots, id).map_err(|e| e.to_string())?;
        if resolved.origin.pack_id().is_none() {
            return Err(
                "Model pins apply to pack addons; edit this addon's definition instead".into(),
            );
        }
        if self
            .delegate_models
            .as_ref()
            .and_then(Option::as_ref)
            .is_some_and(|models| !models.is_empty())
            && resolved.item.frontmatter.delegate.is_none()
        {
            return Err("A delegate model pin requires the addon to declare a delegate".into());
        }
        Ok(())
    }

    fn apply(self, pin: &mut AddonPin) {
        if let Some(models) = self.models {
            pin.models = models;
        }
        if let Some(models) = self.delegate_models {
            pin.delegate_models = models;
        }
    }
}

pub fn addon_definition_path(
    roots: &LibraryRoots,
    origin: &Origin,
    id: &str,
) -> Result<PathBuf, String> {
    if !cairn_domain::is_recipe_id(id) {
        return Err(format!(
            "Invalid addon id {id:?}: use ASCII letters, digits, hyphens or underscores"
        ));
    }
    if let Origin::Pack { id: pack } = origin {
        return Err(cairn_config::library::pack_edit_refusal(
            LibraryKind::Addon,
            id,
            pack,
        ));
    }
    let dir = roots
        .layer_dir(LibraryKind::Addon, origin)
        .ok_or("Missing addon library layer")?;
    let matched = cairn_config::library::matching_definition(&dir, id, |path| {
        cairn_config::library::file_definition(path, "md")
    })?;
    Ok(matched.unwrap_or_else(|| dir.join(format!("{id}.md"))))
}

pub fn write_addon_definition(
    roots: &LibraryRoots,
    origin: &Origin,
    id: &str,
    content: Option<&str>,
    create: bool,
    preview: bool,
) -> Result<PathBuf, String> {
    let path = addon_definition_path(roots, origin, id)?;
    if create && path.exists() {
        return Err(format!("Addon already exists: {id}"));
    }
    if let Some(content) = content {
        let canonical = path
            .file_stem()
            .and_then(|name| name.to_str())
            .ok_or("Invalid addon filename")?;
        addons::parse_addon(canonical, content, origin.clone())?;
        if !preview {
            let dir = path.parent().ok_or("Missing addon directory")?;
            std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
            let mut temporary = tempfile::NamedTempFile::new_in(dir).map_err(|e| e.to_string())?;
            temporary
                .write_all(content.as_bytes())
                .map_err(|e| e.to_string())?;
            if create {
                temporary.persist_noclobber(&path)
            } else {
                temporary.persist(&path)
            }
            .map_err(|e| e.to_string())?;
        }
    } else {
        if !path.is_file() {
            return Err(format!("Addon not found: {id}"));
        }
        if !preview {
            std::fs::remove_file(&path).map_err(|e| e.to_string())?;
        }
    }
    Ok(path)
}

impl Orchestrator {
    pub(crate) fn list_addon_entries(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<(Vec<AddonConfig>, Vec<InvalidConfig>), String> {
        let mut configs = Vec::new();
        let mut invalid = Vec::new();
        let mut collect =
            |roots: &LibraryRoots, pid: Option<&str>, project_only: bool| -> Result<(), String> {
                for row in addons::list_addon_rows(roots)? {
                    let is_project = row.origin.is_project();
                    if project_only && !is_project {
                        continue;
                    }
                    match row.entry {
                        ConfigResult::Ok(file) if row.status.is_active() || is_project => {
                            configs.push(AddonConfig::from_file(file, pid));
                        }
                        ConfigResult::Ok(_) => {}
                        ConfigResult::Err { path, error } => invalid.push(InvalidConfig {
                            id: row.name,
                            entity_type: "addon".into(),
                            path: path.display().to_string(),
                            project_id: pid.filter(|_| is_project).map(str::to_string),
                            origin: row.origin,
                            error,
                        }),
                    }
                }
                Ok(())
            };
        if let Some(ws) = workspace_id {
            self.workspace_write_root(ws)?;
        }
        match (workspace_id, project_id) {
            (_, Some(pid)) => collect(
                &self.library_roots(Some(pid))?,
                Some(pid),
                workspace_id.is_none(),
            )?,
            (Some(_), None) => collect(&self.library_roots(None)?, None, false)?,
            (None, None) => {
                collect(&self.library_roots(None)?, None, false)?;
                for (pid, roots) in self.all_project_library_roots()? {
                    collect(&roots, Some(&pid), true)?;
                }
            }
        }
        configs
            .sort_by(|a, b| (&a.name, &a.id, &a.project_id).cmp(&(&b.name, &b.id, &b.project_id)));
        Ok((configs, invalid))
    }

    pub fn list_addon_configs(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<Vec<AddonConfig>, String> {
        self.list_addon_entries(workspace_id, project_id)
            .map(|(configs, _)| configs)
    }

    pub fn get_addon_config(
        &self,
        id: &str,
        project_id: Option<&str>,
    ) -> Result<Option<AddonConfig>, String> {
        let roots = self.library_roots(project_id)?;
        let resolved = match project_id {
            Some(_) => addons::find_addon_in(
                &roots,
                &roots
                    .project_origin()
                    .ok_or("Missing project addon layer")?,
                id,
            ),
            None => addons::resolve_addon(&roots, id),
        };
        match resolved {
            Ok(resolved) => Ok(Some(AddonConfig::from_file(resolved.item, project_id))),
            Err(error) if error.is_not_found() => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    pub fn create_addon_config(
        &self,
        input: CreateAddonConfig,
        principal: Option<&PrincipalRef>,
    ) -> Result<AddonConfig, String> {
        if input.workspace_id.is_none() == input.project_id.is_none() {
            return Err("Exactly one of workspaceId or projectId must be set".into());
        }
        let input_body = addons::render_addon(&input.frontmatter, &input.body)?;
        self.edit_addon_config(
            &input.id,
            input.project_id.as_deref(),
            input.workspace_id.as_deref(),
            Some(&input_body),
            true,
            principal,
        )?
        .ok_or_else(|| "Created addon did not load".to_string())
    }

    pub fn update_addon_config(
        &self,
        id: &str,
        input: UpdateAddonConfig,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<AddonConfig, String> {
        let input_body = addons::render_addon(&input.frontmatter, &input.body)?;
        self.edit_addon_config(
            id,
            project_id,
            workspace_id,
            Some(&input_body),
            false,
            principal,
        )?
        .ok_or_else(|| "Updated addon did not load".to_string())
    }

    pub fn delete_addon_config(
        &self,
        id: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<(), String> {
        self.edit_addon_config(id, project_id, workspace_id, None, false, principal)
            .map(drop)
    }

    #[allow(clippy::too_many_arguments)]
    fn edit_addon_config(
        &self,
        id: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        content: Option<&str>,
        create: bool,
        principal: Option<&PrincipalRef>,
    ) -> Result<Option<AddonConfig>, String> {
        if let Some(ws) = workspace_id {
            self.workspace_write_root(ws)?;
        }
        let project = project_id
            .map(|pid| self.project_write(pid, principal))
            .transpose()?;
        let workspace_roots = LibraryRoots::workspace(&self.config_dir);
        let roots = project
            .as_ref()
            .map_or(&workspace_roots, ProjectWrite::roots);
        let origin = match project_id {
            Some(_) => roots
                .project_origin()
                .ok_or("Missing project addon layer")?,
            None => Origin::Workspace,
        };
        let path = addon_definition_path(roots, &origin, id)?;
        crate::config::ensure_project_config_write_allowed(
            project.as_ref().and_then(ProjectWrite::reviewed_checkout),
        )?;
        let live_roots = project_id
            .filter(|_| project.as_ref().is_some_and(ProjectWrite::is_operator_save))
            .map(|pid| self.library_roots(Some(pid)))
            .transpose()?;
        if let Some(live_roots) = &live_roots {
            let real_path = addon_definition_path(live_roots, &origin, id)?;
            cairn_core_base::operator_save::stage_ignored(&real_path)?;
        }
        if !create && !path.is_file() {
            return Err(format!("Addon not found in {origin}: {id}"));
        }
        let path = write_addon_definition(roots, &origin, id, content, create, false)?;
        let result = content
            .map(|_| {
                addons::find_addon_in(roots, &origin, id)
                    .map(|r| AddonConfig::from_file(r.item, project_id))
            })
            .transpose()
            .map_err(|e| e.to_string())?;
        let verb = match (content, create) {
            (None, _) => "delete",
            (_, true) => "create",
            _ => "update",
        };
        let message = format!("cairn: {verb} addon {id}");
        match project {
            Some(ProjectWrite::Store(staging)) => {
                staging.commit(self, &message)?;
            }
            Some(ProjectWrite::Operator { .. }) => {}
            _ => crate::config::commit_and_maybe_push(&[path], &message, Some(&self.config_dir)),
        }
        if let Some(project_id) = project_id.filter(|_| content.is_none() && live_roots.is_some()) {
            let project_id = project_id.to_owned();
            let orch = self.clone();
            let name = id.to_owned();
            cairn_core_base::operator_save::describe_reset(id, move || {
                let live_roots = orch.library_roots(Some(&project_id))?;
                match addons::resolve_addon(&live_roots, &name) {
                    Ok(resolved) => Ok(Some(resolved.origin)),
                    Err(error) if error.is_not_found() => Ok(None),
                    Err(error) => Err(error.to_string()),
                }
            });
        }
        self.emit_addon_config_change(verb, id);
        Ok(result)
    }

    pub fn emit_addon_config_change(&self, action: &str, id: &str) {
        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "addon", "action": action, "id": id}),
        );
    }

    pub fn apply_addon_model_pins(
        &self,
        roots: &LibraryRoots,
        id: &str,
        pins: AddonModelPins,
    ) -> Result<AddonConfig, String> {
        pins.validate(roots, id)?;
        let path = addons::update_addon_pin(roots, id, |pin| pins.apply(pin))?;
        crate::config::commit_and_maybe_push(
            &[path],
            &format!("cairn: pin models for addon {id}"),
            Some(&self.config_dir),
        );
        let resolved = addons::resolve_addon(roots, id).map_err(|e| e.to_string())?;
        self.emit_addon_config_change("modified", &resolved.item.id);
        Ok(AddonConfig::from_file(resolved.item, None))
    }

    pub fn pin_addon_models(&self, id: &str, pins: AddonModelPins) -> Result<AddonConfig, String> {
        self.apply_addon_model_pins(&LibraryRoots::workspace(&self.config_dir), id, pins)
    }
}
