use std::path::{Path, PathBuf};

use cairn_domain::{is_recipe_id, ConfirmPolicy};
use cairn_uri::{parse_uri, CairnResource};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

pub use crate::agent_pins::AddonPin;
pub use cairn_domain::{AddonArtifact, AddonDelegate, AddonFrontmatter, PinnedAddon};

use crate::agent_pins::{self, AgentPins};
use crate::library::{
    self, LibraryItem, LibraryKind, LibraryRef, LibraryRoots, Listed, Origin, ResolveError,
    Resolved,
};
use crate::ConfigResult;

const KIND: LibraryKind = LibraryKind::Addon;

#[derive(Clone, Debug)]
pub struct FileAddon {
    pub id: String,
    pub frontmatter: AddonFrontmatter,
    pub body: String,
    pub origin: Origin,
    pub file_path: PathBuf,
    pub pin: AddonPin,
    pub authored_models: AddonPin,
    revision: String,
}

impl LibraryItem for FileAddon {
    fn library_id(&self) -> &str {
        &self.id
    }

    fn authority(&self) -> Map<String, Value> {
        let mut fields = Map::new();
        if let Some(models) = &self.frontmatter.models {
            fields.insert("models".into(), json!(models));
        }
        if let Some(delegate) = &self.frontmatter.delegate {
            fields.insert("delegate".into(), json!(delegate));
        }
        if let Some(artifact) = &self.frontmatter.artifact {
            fields.insert("artifact".into(), json!(artifact));
        }
        fields
    }
}

impl FileAddon {
    pub fn is_core(&self) -> bool {
        ["plan", "team", "coordinate"]
            .iter()
            .any(|id| self.id.eq_ignore_ascii_case(id))
    }

    pub fn name(&self) -> &str {
        self.frontmatter.name.as_deref().unwrap_or(&self.id)
    }

    fn apply_pin(&mut self, pins: &AgentPins) {
        if !matches!(self.origin, Origin::Pack { .. }) {
            return;
        }
        let Some(pin) = pins.addons.get(&self.id) else {
            return;
        };
        self.pin.models.clone_from(&pin.models);
        if let Some(models) = &pin.models {
            self.frontmatter.models = Some(models.clone());
        }
        if let Some(delegate) = &mut self.frontmatter.delegate {
            self.pin.delegate_models.clone_from(&pin.delegate_models);
            if let Some(models) = &pin.delegate_models {
                delegate.models = Some(models.clone());
            }
        }
    }

    fn into_pin(self) -> PinnedAddon {
        let address = match self.origin {
            Origin::Project { key } => cairn_uri::build_project_addon_uri(&key, &self.id),
            Origin::Workspace => cairn_uri::build_addon_uri(&self.id),
            Origin::Pack { id } => library::pack_item_uri(&id, KIND, &self.id),
        };
        PinnedAddon {
            id: self.id,
            address,
            revision: self.revision,
            frontmatter: self.frontmatter,
            body: self.body,
        }
    }
}

pub fn parse_addon(id: &str, content: &str, origin: Origin) -> Result<FileAddon, String> {
    if !is_recipe_id(id) {
        return Err(format!(
            "Invalid addon id '{id}': use letters, digits, dashes or underscores"
        ));
    }
    let (yaml, body) = crate::markdown_frontmatter::split_yaml_frontmatter_body(content)?;
    let mut frontmatter = serde_yaml::from_str::<AddonFrontmatter>(yaml)
        .map_err(|error| format!("Invalid addon frontmatter: {error}"))?;
    for (key, models) in [
        ("models", frontmatter.models.as_ref()),
        (
            "delegate.models",
            frontmatter
                .delegate
                .as_ref()
                .and_then(|delegate| delegate.models.as_ref()),
        ),
    ] {
        if models.is_some_and(Vec::is_empty) {
            return Err(format!(
                "{key} must contain at least one entry; omit the key to inherit"
            ));
        }
    }
    crate::contextual_packages::normalize_bundles(&mut frontmatter.bundles)?;
    if frontmatter
        .delegate
        .as_ref()
        .is_some_and(|delegate| delegate.agent.trim().is_empty())
    {
        return Err("delegate.agent must name an agent".into());
    }
    let artifact = frontmatter.artifact.as_ref();
    for (addon, name, policy) in [
        ("plan", "plan", ConfirmPolicy::User),
        ("coordinate", "board", ConfirmPolicy::Auto),
    ] {
        if id.eq_ignore_ascii_case(addon)
            && !artifact.is_some_and(|value| value.name == name && value.confirm_policy == policy)
        {
            let policy = match policy {
                ConfirmPolicy::User => "user",
                ConfirmPolicy::Auto => "auto",
            };
            return Err(format!(
                "Addon '{id}' requires artifact.name: {name} and artifact.confirmPolicy: {policy}"
            ));
        }
    }
    if let Some(artifact) = artifact {
        if !is_recipe_id(&artifact.name)
            || ["create-pr", "verdict", "review-verdict"]
                .iter()
                .any(|name| artifact.name.eq_ignore_ascii_case(name))
        {
            return Err(format!(
                "Invalid or reserved artifact name '{}'",
                artifact.name
            ));
        }
        if !artifact.schema.is_object() {
            return Err("artifact.schema must be a JSON Schema object".into());
        }
        jsonschema::validator_for(&artifact.schema)
            .map_err(|error| format!("Invalid artifact.schema: {error}"))?;
    }

    let authored_models = AddonPin {
        models: frontmatter.models.clone(),
        delegate_models: frontmatter
            .delegate
            .as_ref()
            .and_then(|delegate| delegate.models.clone()),
    };
    Ok(FileAddon {
        id: id.to_owned(),
        frontmatter,
        body: body.to_owned(),
        origin,
        file_path: PathBuf::new(),
        pin: AddonPin::default(),
        authored_models,
        revision: hex::encode(Sha256::digest(content.as_bytes())),
    })
}

pub fn render_addon(frontmatter: &AddonFrontmatter, body: &str) -> Result<String, String> {
    let yaml = serde_yaml::to_string(frontmatter).map_err(|error| error.to_string())?;
    Ok(format!("---\n{yaml}---\n{body}"))
}

fn load_file(path: &Path, id: &str, origin: &Origin) -> ConfigResult<FileAddon> {
    let result = std::fs::read_to_string(path)
        .map_err(|error| error.to_string())
        .and_then(|content| parse_addon(id, &content, origin.clone()));
    match result {
        Ok(mut addon) => {
            addon.file_path = path.to_owned();
            ConfigResult::Ok(addon)
        }
        Err(error) => ConfigResult::Err {
            path: path.to_owned(),
            error,
        },
    }
}

fn load_in(dir: &Path, id: &str, origin: &Origin) -> Option<ConfigResult<FileAddon>> {
    library::load_matching(
        dir,
        id,
        |path| library::file_definition(path, "md"),
        |path| {
            let canonical = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .unwrap_or(id);
            load_file(&path, canonical, origin)
        },
    )
}

fn enumerate(
    dir: &Path,
    origin: &Origin,
) -> Result<Vec<(String, ConfigResult<FileAddon>)>, String> {
    std::fs::read_dir(dir)
        .map_err(|error| format!("Cannot read addons in {}: {error}", dir.display()))?
        .map(|entry| {
            entry
                .map(|entry| entry.path())
                .map_err(|error| error.to_string())
        })
        .filter_map(|path| match path {
            Ok(path) => library::file_definition(&path, "md")
                .map(|(id, _)| Ok((id.to_owned(), load_file(&path, id, origin)))),
            Err(error) => Some(Err(error)),
        })
        .collect()
}

pub fn list_addon_rows(roots: &LibraryRoots) -> Result<Vec<Listed<FileAddon>>, String> {
    let pins = agent_pins::load_pins(&roots.workspace);
    Ok(roots
        .list(KIND, enumerate)?
        .into_iter()
        .map(|row| {
            row.map(|mut addon| {
                addon.apply_pin(&pins);
                addon
            })
        })
        .collect())
}

pub fn resolve_addon(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<Resolved<FileAddon>, ResolveError> {
    let invalid = |error| ResolveError::Invalid {
        path: PathBuf::new(),
        error,
        origin: None,
    };
    let mut resolved = match parse_uri(reference) {
        Some(CairnResource::Addon { addon_id }) => {
            roots.resolve(KIND, &LibraryRef::Bare(addon_id), load_in)
        }
        Some(CairnResource::ProjectAddon { project, addon_id }) => {
            let origin = roots
                .project_origin()
                .filter(|origin| matches!(origin, Origin::Project { key } if key.eq_ignore_ascii_case(&project)))
                .ok_or_else(|| ResolveError::NotFound {
                    kind: KIND,
                    name: reference.to_owned(),
                })?;
            roots.resolve_in(KIND, &origin, &addon_id, load_in)
        }
        _ => {
            let parsed = LibraryRef::parse(KIND, reference).map_err(invalid)?;
            if !is_recipe_id(parsed.name()) {
                return Err(invalid(format!("Invalid addon reference '{reference}'")));
            }
            roots.resolve(KIND, &parsed, load_in)
        }
    }?;
    resolved
        .item
        .apply_pin(&agent_pins::load_pins(&roots.workspace));
    Ok(resolved)
}

pub fn find_addon_in(
    roots: &LibraryRoots,
    layer: &Origin,
    id: &str,
) -> Result<Resolved<FileAddon>, ResolveError> {
    let mut resolved = roots.find_in(KIND, layer, id, load_in)?;
    resolved
        .item
        .apply_pin(&agent_pins::load_pins(&roots.workspace));
    Ok(resolved)
}

pub fn resolve_and_pin_addon(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<PinnedAddon, ResolveError> {
    Ok(resolve_addon(roots, reference)?.item.into_pin())
}

pub fn update_addon_pin(
    roots: &LibraryRoots,
    reference: &str,
    update: impl FnOnce(&mut AddonPin),
) -> Result<PathBuf, String> {
    let _guard = agent_pins::LIBRARY_PIN_WRITES
        .lock()
        .map_err(|_| "Library pin write lock was poisoned")?;
    let addon = resolve_addon(roots, reference)?.item;
    if !matches!(addon.origin, Origin::Pack { .. }) {
        return Err("Model pins apply to pack addons; edit this addon's definition instead".into());
    }
    let mut pins = agent_pins::load_pins(&roots.workspace);
    let mut pin = pins.addons.remove(&addon.id).unwrap_or_default();
    let previous_delegate = pin.delegate_models.clone();
    update(&mut pin);
    pin.normalize();
    if pin.delegate_models != previous_delegate
        && pin.delegate_models.is_some()
        && addon.frontmatter.delegate.is_none()
    {
        return Err("A delegate model pin requires the addon to declare a delegate".into());
    }
    if !pin.is_empty() {
        pins.addons.insert(addon.id, pin);
    }
    agent_pins::save_pins(&roots.workspace, &pins)
}

pub fn set_addon_pin(
    roots: &LibraryRoots,
    reference: &str,
    pin: AddonPin,
) -> Result<PathBuf, String> {
    update_addon_pin(roots, reference, |current| *current = pin)
}

#[cfg(test)]
mod tests;
