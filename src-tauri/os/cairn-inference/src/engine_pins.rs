use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, RwLock};

use serde::{Deserialize, Serialize};

use crate::fit::{base_templates, Template};
use crate::profile::{is_pinned_image, Artifact, Engine, InferenceProfile, Native, ProfileOrigin};

pub const ENGINE_PINS_SCHEMA: u32 = 1;

pub const ENGINE_PINS_FILE: &str = "engine-pins.json";

static CURRENT: RwLock<Option<Arc<EnginePins>>> = RwLock::new(None);

fn embedded() -> Arc<EnginePins> {
    static EMBEDDED: OnceLock<Arc<EnginePins>> = OnceLock::new();
    EMBEDDED
        .get_or_init(|| Arc::new(EnginePins::embedded().clone()))
        .clone()
}

pub fn current() -> Arc<EnginePins> {
    CURRENT
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
        .unwrap_or_else(embedded)
}

pub fn install(pins: EnginePins) -> Option<Arc<EnginePins>> {
    CURRENT
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .replace(Arc::new(pins))
}

pub fn release_tag() -> String {
    format!("engine-pins-v{ENGINE_PINS_SCHEMA}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnginePinFile {
    pub schema: u32,
    pub engines: BTreeMap<String, EnginePin>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnginePin {
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<Artifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
}

impl EnginePin {
    pub fn label(&self) -> String {
        match (&self.artifact, &self.image) {
            (Some(artifact), _) => artifact.version.clone(),
            (None, Some(image)) => format!(
                "{} ({})",
                self.tag.as_deref().unwrap_or("untagged"),
                short_digest(image)
            ),
            (None, None) => "unpinned".into(),
        }
    }
}

fn short_digest(image: &str) -> String {
    match image.rsplit_once("@sha256:") {
        Some((_, digest)) => format!("sha256:{}", &digest[..digest.len().min(12)]),
        None => image.to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "EnginePinFile", into = "EnginePinFile")]
pub struct EnginePins {
    file: EnginePinFile,
    templates: Vec<Template>,
}

impl TryFrom<EnginePinFile> for EnginePins {
    type Error = String;

    fn try_from(file: EnginePinFile) -> Result<Self, String> {
        if file.schema != ENGINE_PINS_SCHEMA {
            return Err(format!(
                "the engine pins are schema {}, and this build reads schema {ENGINE_PINS_SCHEMA}",
                file.schema
            ));
        }
        let mut templates = Vec::new();
        for base in base_templates() {
            let id = &base.id;
            let Some(pin) = file.engines.get(id) else {
                return Err(format!("the engine pins pin no engine for template {id}"));
            };
            let problem = |why: &str| Err(format!("the engine pin for template {id}: {why}"));
            if pin.reason.trim().is_empty() {
                return problem("reason is empty");
            }
            let command = match (&base.args, pin) {
                (
                    None,
                    EnginePin {
                        image: Some(image),
                        tag: Some(tag),
                        artifact: None,
                        program: None,
                        ..
                    },
                ) => {
                    if !is_pinned_image(image) {
                        return problem("image is not pinned by digest (name@sha256:<64 hex>)");
                    }
                    if tag.is_empty()
                        || tag
                            .chars()
                            .any(|c| c.is_whitespace() || c.is_control() || c == '@')
                    {
                        return problem("tag is not a tag name");
                    }
                    base.command.clone().unwrap_or_default()
                }
                (
                    Some(args),
                    EnginePin {
                        artifact: Some(artifact),
                        program: Some(program),
                        image: None,
                        tag: None,
                        ..
                    },
                ) => {
                    if let Some(why) = artifact.problem() {
                        return problem(why);
                    }
                    let native = Native {
                        server: base.server,
                        artifact: artifact.clone(),
                        program: program.clone(),
                        args: args.clone(),
                        env: BTreeMap::new(),
                        context: None,
                        disk_cache_bytes: None,
                    };
                    if let Some(why) = native.program_problem() {
                        return problem(why);
                    }
                    std::iter::once(program.clone())
                        .chain(args.iter().cloned())
                        .collect()
                }
                (None, _) => {
                    return problem("a container template's engine is an image and the tag it was read from, and nothing else")
                }
                (Some(_), _) => {
                    return problem("a native template's engine is an artifact and the program in it, and nothing else")
                }
            };
            templates.push(Template {
                id: id.clone(),
                server: base.server,
                family: base.family,
                runtime: base.runtime,
                arch: base.arch,
                image: pin.image.clone(),
                artifact: pin.artifact.clone(),
                formats: base.formats.clone(),
                command,
                notes: base.notes.clone(),
            });
        }
        Ok(Self { file, templates })
    }
}

impl From<EnginePins> for EnginePinFile {
    fn from(pins: EnginePins) -> Self {
        pins.file
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PinLag {
    pub template: String,
    pub runs: String,
    pub pinned: String,
}

impl EnginePins {
    pub fn parse(text: &str) -> Result<Self, String> {
        let file: EnginePinFile = serde_json::from_str(text)
            .map_err(|error| format!("the engine pins do not parse: {error}"))?;
        Self::try_from(file)
    }

    pub fn embedded() -> &'static Self {
        static EMBEDDED: OnceLock<EnginePins> = OnceLock::new();
        EMBEDDED.get_or_init(|| {
            Self::parse(include_str!("../engine-pins.json"))
                .unwrap_or_else(|why| panic!("engine-pins.json: {why}"))
        })
    }

    pub fn templates(&self) -> &[Template] {
        &self.templates
    }

    pub fn template(&self, id: &str) -> Option<&Template> {
        self.templates.iter().find(|template| template.id == id)
    }

    pub fn pin(&self, template: &str) -> Option<&EnginePin> {
        self.file.engines.get(template)
    }

    fn template_of(&self, profile: &InferenceProfile) -> Option<&Template> {
        let same_engine = |template: &&Template| match &profile.engine {
            Engine::Native(native) => {
                template.artifact.is_some() && template.server == native.server
            }
            Engine::Container(container) => {
                template.server == container.server
                    && template.image.as_deref().map(repository)
                        == Some(repository(&container.image))
            }
            Engine::Command { .. } => false,
        };
        if let ProfileOrigin::Generated {
            starting_template: Some(id),
            ..
        } = &profile.origin
        {
            if let Some(template) = self.template(id).filter(same_engine) {
                return Some(template);
            }
        }
        let runtime = profile.requirements.accelerator.map(|a| a.runtime);
        let mut matching = self
            .templates
            .iter()
            .filter(same_engine)
            .filter(|template| runtime.is_none_or(|runtime| template.runtime == runtime));
        let only = matching.next()?;
        matching.next().is_none().then_some(only)
    }

    pub fn lag(&self, profile: &InferenceProfile) -> Option<PinLag> {
        let template = self.template_of(profile)?;
        let pin = self.pin(&template.id)?;
        let runs = match (&profile.engine, &pin.artifact, &pin.image) {
            (Engine::Native(native), Some(pinned), _) => {
                if native.artifact.sha256 == pinned.sha256 {
                    return None;
                }
                native.artifact.version.clone()
            }
            (Engine::Container(container), _, Some(pinned)) => {
                if container.image == *pinned {
                    return None;
                }
                short_digest(&container.image)
            }
            _ => return None,
        };
        Some(PinLag {
            template: template.id.clone(),
            runs,
            pinned: pin.label(),
        })
    }
}

fn repository(image: &str) -> &str {
    let name = image.split_once('@').map_or(image, |(name, _)| name);
    match name.rsplit_once(':') {
        Some((repo, tag)) if !tag.contains('/') => repo,
        _ => name,
    }
}
