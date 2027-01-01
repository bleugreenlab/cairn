use cairn_inference::fit::{dtype_label, profile_id};
use cairn_inference::hf::{HfRepo, WeightFormat};
use cairn_inference::import::{self, Files, ImportError, ImportSpec, Missing};
use cairn_inference::profile::is_secret_name;
use cairn_inference::{
    Engine, InferenceProfile, Inventory, Model, ModelRef, ProfileOrigin, RecordSource,
    Requirements, Server, WeightFile,
};
use sha2::{Digest, Sha256};

use crate::inference_models::{read_repo, Hub};
use cairn_core::internal::orchestrator::inference::{write_inventory, Authoring, Removals};
use cairn_core_base::storage::LocalDb;
use cairn_fleet::models::inventory::load_inventory;

fn github_repo(url: &str) -> Result<(String, String), String> {
    let path = url
        .trim_end_matches('/')
        .trim_end_matches(".git")
        .strip_prefix("https://github.com/")
        .ok_or_else(|| {
            format!("{url} is not a GitHub repository URL (https://github.com/<owner>/<repo>); Cairn imports only from GitHub")
        })?;
    match path.split('/').collect::<Vec<_>>().as_slice() {
        [owner, repo] if !owner.is_empty() && !repo.is_empty() => {
            Ok((owner.to_string(), repo.to_string()))
        }
        _ => Err(format!("{url} does not name one repository")),
    }
}

pub async fn resolve_commit(hub: &dyn Hub, url: &str, reference: &str) -> Result<String, String> {
    let (owner, repo) = github_repo(url)?;
    let body = hub
        .fetch(
            format!("https://api.github.com/repos/{owner}/{repo}/commits/{reference}"),
            vec![("Accept", "application/vnd.github+json".into())],
        )
        .await?
        .ok_or_else(|| format!("{url} has no commit {reference}"))?;
    serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|value| value.get("sha")?.as_str().map(str::to_string))
        .ok_or_else(|| format!("GitHub's answer for {url}@{reference} names no commit"))
}

async fn read_file(hub: &dyn Hub, url: &str, commit: &str, path: &str) -> Result<String, String> {
    let (owner, repo) = github_repo(url)?;
    hub.get(format!(
        "https://raw.githubusercontent.com/{owner}/{repo}/{commit}/{path}"
    ))
    .await?
    .ok_or_else(|| format!("{url} has no {path} at {commit}"))
}

#[doc(hidden)]
pub fn image_parts(image: &str) -> Option<(String, String, String)> {
    let (name, tag) = match image.rsplit_once(':') {
        Some((name, tag)) if !tag.contains('/') => (name, tag),
        _ => (image, "latest"),
    };
    let (host, repo) = match name.split_once('/') {
        Some((host, repo)) if host.contains('.') || host.contains(':') => {
            (host.to_string(), repo.to_string())
        }
        Some(_) => ("docker.io".to_string(), name.to_string()),
        None => ("docker.io".to_string(), format!("library/{name}")),
    };
    Some((host, repo, tag.to_string()))
}

const MANIFEST_TYPES: &str = "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json";

pub async fn pin_image(hub: &dyn Hub, image: &str) -> Result<String, String> {
    let (host, repo, tag) =
        image_parts(image).ok_or_else(|| format!("{image} is not an image name"))?;
    let (registry, token_url) = match host.as_str() {
        "docker.io" => (
            "registry-1.docker.io".to_string(),
            format!("https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:pull"),
        ),
        "ghcr.io" => (
            host.clone(),
            format!("https://ghcr.io/token?scope=repository:{repo}:pull"),
        ),
        "nvcr.io" => (
            host.clone(),
            format!("https://nvcr.io/proxy_auth?scope=repository:{repo}:pull"),
        ),
        other => {
            return Err(format!(
                "Cairn does not know how to ask registry {other} for a digest; give the image pinned by digest"
            ))
        }
    };
    let token = hub
        .get(token_url)
        .await?
        .and_then(|body| {
            let value: serde_json::Value = serde_json::from_str(&body).ok()?;
            value
                .get("token")
                .or_else(|| value.get("access_token"))?
                .as_str()
                .map(str::to_string)
        })
        .ok_or_else(|| format!("{host} gave no anonymous token for {repo}"))?;
    let manifest = hub
        .fetch(
            format!("https://{registry}/v2/{repo}/manifests/{tag}"),
            vec![
                ("Accept", MANIFEST_TYPES.to_string()),
                ("Authorization", format!("Bearer {token}")),
            ],
        )
        .await?
        .ok_or_else(|| format!("{host} has no {repo}:{tag}"))?;
    let digest = Sha256::digest(manifest.as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    let name = image.rsplit_once(':').map_or(image, |(name, _)| name);
    Ok(format!("{name}@sha256:{hex}"))
}

pub fn weight_files(
    repo: &HfRepo,
    server: Server,
    gguf_file: Option<&str>,
) -> Result<Vec<WeightFile>, String> {
    let pick = |format: WeightFormat| {
        repo.weights_of(format)
            .map(|file| WeightFile {
                repo: repo.repo.clone(),
                revision: repo.revision.clone(),
                path: file.path.clone(),
                sha256: file.sha256.clone(),
                size: Some(file.size),
            })
            .collect::<Vec<_>>()
    };
    let files = match server {
        Server::Vllm => pick(WeightFormat::Safetensors),
        Server::MlxLm | Server::Omlx => {
            return Err(
                "MLX runs natively on Apple silicon, and a compose service is a container".into(),
            )
        }
        Server::LlamaCpp => {
            let all = pick(WeightFormat::Gguf);
            match gguf_file {
                Some(path) => all.into_iter().filter(|w| w.path == path).collect(),
                None if all.len() == 1 => all,
                None => {
                    return Err(format!(
                        "{} holds {} GGUF files; name one as weights \"{}:<file>\"",
                        repo.repo,
                        all.len(),
                        repo.repo
                    ))
                }
            }
        }
    };
    if files.is_empty() {
        return Err(format!(
            "{} at {} has no weight files a {} profile can pin",
            repo.repo,
            repo.revision,
            server.as_str()
        ));
    }
    Ok(files)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportRefusal {
    Compile(ImportError),
    Other(String),
}

impl From<String> for ImportRefusal {
    fn from(reason: String) -> Self {
        Self::Other(reason)
    }
}

impl std::fmt::Display for ImportRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Compile(error) => error.fmt(f),
            Self::Other(reason) => f.write_str(reason),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Secrets {
    Resolve,
    Reference,
}

fn reference(name: &str) -> String {
    format!("${{{name}}}")
}

#[derive(Debug, Clone)]
pub struct Candidate {
    pub spec: ImportSpec,
    pub profile: InferenceProfile,
    pub notes: Vec<String>,
    pub references: Vec<String>,
}

pub async fn resolve(
    inventory: &Inventory,
    hub: &dyn Hub,
    spec: &ImportSpec,
    secrets: Secrets,
) -> Result<Candidate, ImportRefusal> {
    let model: Model = inventory.models.get(&spec.model).cloned().ok_or_else(|| {
        format!(
            "model {} is not registered; append it to cairn://inference/models first",
            spec.model
        )
    })?;
    let mut spec = spec.clone();
    spec.commit = resolve_commit(hub, &spec.url, &spec.commit).await?;
    let mut files = Files {
        compose: read_file(hub, &spec.url, &spec.commit, &spec.compose).await?,
        env_files: Vec::new(),
    };
    for path in &spec.env_files {
        let text = read_file(hub, &spec.url, &spec.commit, path).await?;
        files.env_files.push((path.clone(), text));
    }

    let caller_spec = spec.clone();
    let mut references = std::collections::BTreeSet::new();
    let mut withheld: Vec<(String, String)> = Vec::new();
    if secrets == Secrets::Reference {
        let mut given = std::collections::BTreeMap::new();
        for (_, text) in &files.env_files {
            given.extend(import::parse_env_file(text));
        }
        given.extend(spec.env.clone());
        for (name, value) in given {
            if is_secret_name(&name) && !value.is_empty() && value != reference(&name) {
                spec.env.insert(name.clone(), reference(&name));
                references.insert(name.clone());
                withheld.push((name, value));
            }
        }
    }
    let mut compiled = match import::compile(&spec, &files) {
        Err(error) if secrets == Secrets::Reference => {
            let unset: Vec<String> = error
                .missing
                .iter()
                .filter_map(|missing| missing.key.strip_prefix("env."))
                .filter(|name| is_secret_name(name) && !spec.env.contains_key(*name))
                .map(str::to_string)
                .collect();
            if unset.is_empty() {
                return Err(ImportRefusal::Compile(error));
            }
            for name in unset {
                spec.env.insert(name.clone(), reference(&name));
                references.insert(name);
            }
            import::compile(&spec, &files)
        }
        compiled => compiled,
    }
    .map_err(ImportRefusal::Compile)?;
    let spec = ImportSpec {
        commit: spec.commit,
        ..caller_spec
    };
    if let Some(tagged) = compiled.unpinned_image.take() {
        compiled.container.image = pin_image(hub, &tagged).await.map_err(|why| {
            ImportRefusal::Compile(ImportError {
                missing: vec![Missing {
                    key: "image".into(),
                    meaning: format!("{tagged} pinned by digest (name@sha256:<64 hex>): {why}"),
                }],
                refused: Vec::new(),
            })
        })?;
    }

    let (weights_repo, gguf_file) = match &spec.weights {
        Some(weights) => match weights.split_once(':') {
            Some((repo, file)) => (repo.to_string(), Some(file.to_string())),
            None => (weights.clone(), None),
        },
        None => (model.name.clone(), None),
    };
    let revision = (weights_repo == model.name)
        .then(|| model.revision.clone())
        .flatten();
    let read = read_repo(hub, &weights_repo, revision.as_deref()).await?;
    let server = compiled.container.server;
    let weights = weight_files(&read, server, gguf_file.as_deref())?;
    let quantization = match server {
        Server::LlamaCpp => weights.first().and_then(|w| {
            cairn_inference::hf::HfFile {
                path: w.path.clone(),
                sha256: w.sha256.clone(),
                size: 0,
            }
            .gguf_quantization()
        }),
        Server::Vllm | Server::MlxLm | Server::Omlx => read
            .facts
            .quantization
            .clone()
            .or_else(|| model.facts.dtype.as_deref().map(dtype_label)),
    };
    let id = spec.id.clone().unwrap_or_else(|| {
        profile_id(
            &model.name,
            quantization.as_deref(),
            server,
            None,
            compiled.machines,
        )
    });
    let profile = InferenceProfile {
        decide_wire: None,
        decide_measured_by: None,
        decide_supports_segments: None,
        decide_supports_images: None,
        decide_supports_post_context_adapters: None,
        decide_segment_codecs: vec![],
        decide_segment_frames: vec![],
        segment_packers: vec![],
        id: id.as_str().into(),
        source: RecordSource::Cairn,
        model: ModelRef {
            name: model.name.clone(),
            weights,
            config_files: match server {
                Server::Vllm | Server::MlxLm | Server::Omlx => read.config_files.clone(),
                Server::LlamaCpp => Vec::new(),
            },
            draft: None,
        },
        served_name: model.name.clone(),
        upstream_id: None,
        verbs: model.facts.verbs.clone(),
        modalities: model.facts.modalities.clone(),
        quantization,
        origin: ProfileOrigin::Imported {
            url: spec.url.clone(),
            commit: spec.commit.clone(),
            compose: spec.compose.clone(),
            service: spec.service.clone(),
        },
        engine: Engine::Container(compiled.container),
        requirements: Requirements {
            machines: compiled.machines,
            accelerator: compiled.accelerator,
            interconnect: None,
            memory: None,
        },
        notes: None,
    };
    let mut notes = compiled.notes;
    notes.extend(references.iter().map(|name| {
        format!(
            "kept ${{{name}}} as a named reference: a preview never resolves or shows the value of a secret-named variable, and nothing resolves it at container start either, so the candidate is refused until that entry is removed or given a value that is not a secret (see its problems)"
        )
    }));
    if !withheld.is_empty() {
        let shown = format!(
            "{}\n{}",
            serde_json::to_string(&profile).unwrap_or_default(),
            notes.join("\n")
        );
        if let Some((name, _)) = withheld
            .iter()
            .find(|(_, value)| value.len() >= 4 && shown.contains(value.as_str()))
        {
            return Err(ImportRefusal::Other(format!(
                "the candidate would still carry the value given for {name}, a secret-named variable, through another variable or default, so the preview is refused rather than shown"
            )));
        }
    }
    Ok(Candidate {
        spec,
        profile,
        notes,
        references: references.into_iter().collect(),
    })
}

pub async fn persist(db: &LocalDb, candidate: Candidate) -> Result<String, ImportRefusal> {
    let Candidate {
        spec,
        profile,
        notes,
        ..
    } = candidate;
    let id = profile.id.clone();
    let mut records = Inventory::default();
    records.insert_profile(profile);
    let wrote = write_inventory(
        db,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
    )
    .await?;
    let mut said = format!(
        "Imported profile {id} from {} at {}, service {} of {}.\n{wrote}",
        spec.url, spec.commit, spec.service, spec.compose
    );
    if !notes.is_empty() {
        said.push_str("\nFrom the compose file:\n- ");
        said.push_str(&notes.join("\n- "));
    }
    said.push_str(&format!(
        "\nVerify it on a pool: patch cairn://inference/profiles/{id} {{verify:{{pool:\"<pool>\"}}}}"
    ));
    Ok(said)
}

pub async fn import(
    db: &LocalDb,
    hub: &dyn Hub,
    spec: &ImportSpec,
) -> Result<String, ImportRefusal> {
    let inventory = load_inventory(db).await?;
    let candidate = resolve(&inventory, hub, spec, Secrets::Resolve).await?;
    persist(db, candidate).await
}

pub async fn preview(
    db: &LocalDb,
    hub: &dyn Hub,
    spec: &ImportSpec,
) -> Result<(String, serde_json::Value), ImportRefusal> {
    let inventory = load_inventory(db).await?;
    let candidate = resolve(&inventory, hub, spec, Secrets::Reference).await?;
    let Candidate {
        spec,
        profile,
        notes,
        references,
    } = candidate;
    let id = profile.id.clone();
    let replaces = inventory.profiles.contains_key(&id);
    let problems: Vec<String> = profile.problems().iter().map(ToString::to_string).collect();
    let mut records = Inventory::default();
    records.insert_profile(profile.clone());
    let mut said = format!(
        "Preview of profile {id} from {} at {}, service {} of {}; nothing was written.",
        spec.url, spec.commit, spec.service, spec.compose
    );
    if replaces {
        said.push_str(&format!(
            "\nA profile {id} is already recorded; importing this would replace it."
        ));
    }
    if !notes.is_empty() {
        said.push_str("\nFrom the compose file:\n- ");
        said.push_str(&notes.join("\n- "));
    }
    if !problems.is_empty() {
        said.push_str("\nAs a profile it has these problems:\n- ");
        said.push_str(&problems.join("\n- "));
    }
    said.push_str(&format!("\nThe candidate:\n{}", records.to_yaml()));
    let data = serde_json::json!({
        "preview": true,
        "profile": profile,
        "source": {
            "url": spec.url,
            "commit": spec.commit,
            "compose": spec.compose,
            "service": spec.service,
        },
        "notes": notes,
        "references": references,
        "problems": problems,
        "replaces": replaces,
    });
    Ok((said, data))
}
