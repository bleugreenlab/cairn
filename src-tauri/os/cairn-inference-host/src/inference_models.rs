use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use cairn_inference::hf::{self, HfRepo};
use cairn_inference::{Inventory, Model, WeightFile};
use cairn_models::types::catalog::Modality;
use futures_util::StreamExt;

use cairn_core::internal::orchestrator::inference::{write_inventory, Authoring, Removals};
use cairn_core_base::storage::LocalDb;

pub const HUGGING_FACE: &str = "https://huggingface.co";

const TRUSTED_QUANTIZERS: &[&str] = &["nvidia", "ggml-org", "mlx-community"];

pub type Fetched<'a> = Pin<Box<dyn Future<Output = Result<Option<String>, String>> + Send + 'a>>;

pub trait Hub: Send + Sync {
    fn fetch(&self, url: String, headers: Vec<(&'static str, String)>) -> Fetched<'_>;
    fn get(&self, url: String) -> Fetched<'_> {
        self.fetch(url, Vec::new())
    }
    fn get_bounded(&self, url: String, max_bytes: usize) -> Fetched<'_> {
        Box::pin(async move {
            let body = self.get(url).await?;
            if body.as_ref().is_some_and(|body| body.len() > max_bytes) {
                return Err("Hugging Face search response is too large".into());
            }
            Ok(body)
        })
    }
    fn base(&self) -> &str {
        HUGGING_FACE
    }
}

pub struct Web {
    client: reqwest::Client,
}

impl Web {
    pub fn new() -> Result<Self, String> {
        cairn_tls::client_builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(60))
            .user_agent("cairn-inference")
            .build()
            .map(|client| Self { client })
            .map_err(|error| format!("could not build an HTTP client: {error}"))
    }
}

impl Hub for Web {
    fn get_bounded(&self, url: String, max_bytes: usize) -> Fetched<'_> {
        Box::pin(async move {
            let mut response = self
                .client
                .get(&url)
                .timeout(Duration::from_secs(10))
                .send()
                .await
                .map_err(|error| format!("{url}: {error}"))?
                .error_for_status()
                .map_err(|error| format!("{url}: {error}"))?;
            if response
                .content_length()
                .is_some_and(|len| len > max_bytes as u64)
            {
                return Err("Hugging Face search response is too large".into());
            }
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|error| error.to_string())? {
                if chunk.len() > max_bytes.saturating_sub(body.len()) {
                    return Err("Hugging Face search response is too large".into());
                }
                body.extend_from_slice(&chunk);
            }
            String::from_utf8(body)
                .map(Some)
                .map_err(|error| error.to_string())
        })
    }

    fn fetch(&self, url: String, headers: Vec<(&'static str, String)>) -> Fetched<'_> {
        Box::pin(async move {
            let mut request = self.client.get(&url);
            for (name, value) in headers {
                request = request.header(name, value);
            }
            let response = request
                .send()
                .await
                .map_err(|error| format!("{url}: {error}"))?;
            match response.status().as_u16() {
                404 => Ok(None),
                401 | 403 => Err(format!(
                    "{url} answered {}: it is private or gated, and Cairn reads it without credentials",
                    response.status()
                )),
                _ => {
                    let response = response
                        .error_for_status()
                        .map_err(|error| format!("{url}: {error}"))?;
                    response
                        .text()
                        .await
                        .map(Some)
                        .map_err(|error| format!("{url}: {error}"))
                }
            }
        })
    }
}

const SEARCH_LIMIT: usize = 20;
#[doc(hidden)]
pub const SEARCH_BYTES: usize = 256 * 1024;
// WHY: a build listing entry is about 130 bytes, so a page of a thousand is a true
// count for any model yet.
const BUILDS_LIMIT: usize = 1000;
const BUILDS_BYTES: usize = 512 * 1024;
const FAN_OUT: usize = 4;
const BUILDS_FRESH: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchModel {
    pub base: String,
    pub maker: String,
    pub inputs: Vec<Modality>,
    pub outputs: Vec<Modality>,
    pub builds: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Build {
    pub repo: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantization: Option<String>,
}

fn valid_repo(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 200
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_./".contains(c))
}

async fn listing(hub: &dyn Hub, url: String, max_bytes: usize) -> Result<String, String> {
    tokio::time::timeout(Duration::from_secs(10), hub.get_bounded(url, max_bytes))
        .await
        .map_err(|_| "Hugging Face search timed out".to_string())??
        .ok_or_else(|| "Hugging Face model search is unavailable".to_string())
}

#[derive(serde::Deserialize)]
struct ListedEntry {
    id: String,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    pipeline_tag: Option<String>,
}

pub async fn search(hub: &dyn Hub, query: &str) -> Result<Vec<SearchModel>, String> {
    if query.len() > 200 || query.chars().any(char::is_control) {
        return Err(
            "model search query must be at most 200 bytes without control characters".into(),
        );
    }
    let query = query.trim();
    if query.is_empty() {
        return Ok(Vec::new());
    }
    let mut url = reqwest::Url::parse(&format!("{}/api/models", hub.base().trim_end_matches('/')))
        .map_err(|error| error.to_string())?;
    // WHY: the Hub treats `full` and `config` as presence switches, even with a "false"
    // value.
    url.query_pairs_mut()
        .append_pair("search", query)
        .append_pair("limit", "20");
    let body = listing(hub, url.to_string(), SEARCH_BYTES).await?;
    let entries: Vec<ListedEntry> = serde_json::from_str(&body)
        .map_err(|error| format!("invalid Hugging Face model search response: {error}"))?;
    let mut seen = std::collections::BTreeSet::new();
    let hits: Vec<ListedEntry> = entries
        .into_iter()
        .filter(|entry| valid_repo(&entry.id) && seen.insert(entry.id.to_ascii_lowercase()))
        .take(SEARCH_LIMIT)
        .collect();
    let groups = group_by_base(&hits);
    let models = futures_util::stream::iter(groups.into_iter().map(|group| async move {
        let builds = match builds(hub, &group.base).await {
            Ok(builds) => Some(builds.len()),
            Err(why) => {
                log::warn!("inference: listing {}'s builds failed: {why}", group.base);
                None
            }
        };
        let modalities = match group.pipeline.as_deref().and_then(hf::pipeline_modalities) {
            Some(modalities) => Some(modalities),
            None => read_repo(hub, &group.base, None)
                .await
                .ok()
                .and_then(|read| read.facts.modalities),
        };
        let (inputs, outputs) = modalities.map(|m| (m.input, m.output)).unwrap_or_default();
        SearchModel {
            maker: group
                .base
                .split_once('/')
                .map(|(maker, _)| maker.to_string())
                .unwrap_or_default(),
            base: group.base,
            inputs,
            outputs,
            builds,
        }
    }))
    .buffered(FAN_OUT)
    .collect::<Vec<_>>()
    .await;
    Ok(models)
}

struct BaseGroup {
    base: String,
    pipeline: Option<String>,
}

fn group_by_base(hits: &[ListedEntry]) -> Vec<BaseGroup> {
    let listed: Vec<Option<(String, bool)>> = hits
        .iter()
        .map(|hit| {
            let tags: Vec<&str> = hit.tags.iter().map(String::as_str).collect();
            let tagged = tags
                .iter()
                .any(|tag| tag.starts_with("base_model:quantized:"));
            hf::listed_base(&hit.id, &tags).map(|base| (base, tagged))
        })
        .collect();
    let own_by_name: BTreeMap<String, &str> = hits
        .iter()
        .zip(&listed)
        .filter(|(_, listed)| listed.is_none())
        .filter_map(|(hit, _)| {
            let (_, name) = hit.id.split_once('/')?;
            Some((name.to_ascii_lowercase(), hit.id.as_str()))
        })
        .collect();
    let base_of = |index: usize| -> String {
        let mut base = hits[index].id.clone();
        let mut at = index;
        for _ in 0..hits.len() {
            let Some((next, tagged)) = &listed[at] else {
                break;
            };
            base = if *tagged {
                next.clone()
            } else {
                next.split_once('/')
                    .and_then(|(_, name)| own_by_name.get(&name.to_ascii_lowercase()))
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| next.clone())
            };
            match hits
                .iter()
                .position(|hit| hit.id.eq_ignore_ascii_case(&base))
            {
                Some(found) if found != at => at = found,
                _ => break,
            }
        }
        base
    };
    let mut groups: Vec<BaseGroup> = Vec::new();
    for (index, hit) in hits.iter().enumerate() {
        let base = base_of(index);
        if !valid_repo(&base) {
            continue;
        }
        let own = hit.id.eq_ignore_ascii_case(&base);
        match groups
            .iter_mut()
            .find(|group| group.base.eq_ignore_ascii_case(&base))
        {
            Some(group) if own && hit.pipeline_tag.is_some() => {
                group.pipeline = hit.pipeline_tag.clone();
            }
            Some(group) => {
                if group.pipeline.is_none() {
                    group.pipeline = hit.pipeline_tag.clone();
                }
            }
            None => groups.push(BaseGroup {
                base,
                pipeline: hit.pipeline_tag.clone(),
            }),
        }
    }
    groups
}

type BuildCache = std::sync::Mutex<BTreeMap<(String, String), (std::time::Instant, Vec<Build>)>>;

static BUILDS: BuildCache = std::sync::Mutex::new(BTreeMap::new());

pub async fn builds(hub: &dyn Hub, base: &str) -> Result<Vec<Build>, String> {
    if !valid_repo(base) {
        return Err(format!("{base:?} is not a Hugging Face repository id"));
    }
    let key = (hub.base().to_string(), base.to_string());
    let cached = (!cfg!(any(test, feature = "test-utils")))
        .then(|| {
            BUILDS
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .get(&key)
                .filter(|(at, _)| at.elapsed() < BUILDS_FRESH)
                .map(|(_, builds)| builds.clone())
        })
        .flatten();
    if let Some(builds) = cached {
        return Ok(builds);
    }
    let url = format!(
        "{}/api/models?filter=base_model:quantized:{base}&limit={BUILDS_LIMIT}&expand[]=pipeline_tag",
        hub.base().trim_end_matches('/')
    );
    let body = listing(hub, url, BUILDS_BYTES).await?;
    let entries: Vec<ListedEntry> = serde_json::from_str(&body)
        .map_err(|error| format!("invalid Hugging Face build listing for {base}: {error}"))?;
    let mut seen = std::collections::BTreeSet::new();
    let builds: Vec<Build> = entries
        .into_iter()
        .filter(|entry| {
            valid_repo(&entry.id)
                && !entry.id.eq_ignore_ascii_case(base)
                && seen.insert(entry.id.to_ascii_lowercase())
        })
        .map(|entry| Build {
            quantization: hf::build_label(&entry.id),
            repo: entry.id,
        })
        .collect();
    BUILDS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(key, (std::time::Instant::now(), builds.clone()));
    Ok(builds)
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct RegisteredModel {
    pub message: String,
    pub model: String,
}

pub async fn read_repo(
    hub: &dyn Hub,
    repo: &str,
    revision: Option<&str>,
) -> Result<HfRepo, String> {
    let revision = revision.unwrap_or("main");
    let base = hub.base().trim_end_matches('/');
    let api = hub
        .get(format!(
            "{base}/api/models/{repo}/revision/{revision}?blobs=true"
        ))
        .await?
        .ok_or_else(|| format!("Hugging Face has no repository {repo} at revision {revision}"))?;
    let sha = serde_json::from_str::<serde_json::Value>(&api)
        .ok()
        .and_then(|value| value.get("sha")?.as_str().map(str::to_string))
        .ok_or_else(|| format!("Hugging Face's answer for {repo} names no revision"))?;
    let config = hub
        .get(format!("{base}/{repo}/raw/{sha}/config.json"))
        .await?;
    let mut read = hf::parse(&api, config.as_deref())?;
    if read.gated {
        return Err(format!(
            "{repo} is gated on Hugging Face: downloading it needs its licence accepted with an account, and Cairn holds no Hugging Face credentials"
        ));
    }
    if read.mlx
        && read
            .config_files
            .iter()
            .any(|file| file.path == hf::SAFETENSORS_INDEX)
    {
        // WHY: `resolve`, not `raw`: a large index is stored in LFS.
        if let Some(index) = hub
            .get(format!(
                "{base}/{repo}/resolve/{sha}/{}",
                hf::SAFETENSORS_INDEX
            ))
            .await?
        {
            read.lookup_tables = hf::lookup_table_shards(&index).unwrap_or_default();
        }
    }
    Ok(read)
}

pub struct Resolved {
    pub model: HfRepo,
    pub derivative: Option<HfRepo>,
}

pub async fn resolve(
    hub: &dyn Hub,
    repo: &str,
    revision: Option<&str>,
) -> Result<Resolved, String> {
    let read = read_repo(hub, repo, revision).await?;
    if !read.is_derivative() {
        return Ok(Resolved {
            model: read,
            derivative: None,
        });
    }
    let mut tried = Vec::new();
    for candidate in &read.base_candidates {
        match read_repo(hub, candidate, None).await {
            Ok(base) if !base.is_derivative() => {
                return Ok(Resolved {
                    model: base,
                    derivative: Some(read),
                })
            }
            Ok(_) => tried.push(format!("{candidate} is itself a quantization")),
            Err(why) => tried.push(why),
        }
    }
    Err(format!(
        "{repo} is a quantized derivative, but none of the models it may quantize could be read: {}",
        tried.join("; ")
    ))
}

fn now_ms() -> i64 {
    cairn_fleet::unix_time_ms() as i64
}

fn model_of(read: &HfRepo, at: i64) -> Model {
    Model {
        name: read.repo.clone(),
        source: cairn_inference::RecordSource::Cairn,
        revision: Some(read.revision.clone()),
        facts: read.facts.clone(),
        read_at: Some(at),
    }
}

pub async fn register(
    db: &LocalDb,
    hub: &dyn Hub,
    repo: &str,
    revision: Option<&str>,
) -> Result<String, String> {
    Ok(register_detailed(db, hub, repo, revision).await?.message)
}

pub async fn register_detailed(
    db: &LocalDb,
    hub: &dyn Hub,
    repo: &str,
    revision: Option<&str>,
) -> Result<RegisteredModel, String> {
    let resolved = resolve(hub, repo, revision).await?;
    let model = model_of(&resolved.model, now_ms());
    let mut records = Inventory::default();
    records.insert_model(model.clone());
    let wrote = write_inventory(
        db,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
    )
    .await?;
    let mut said = match &resolved.derivative {
        Some(derivative) => format!(
            "{repo} is a {} quantization of {}, so {} is the model and {repo}'s files are the weights of one of its profiles.\n",
            derivative.facts.quantization.as_deref().unwrap_or("quantized"),
            model.name,
            model.name
        ),
        None => String::new(),
    };
    said.push_str(&format!(
        "Model {} at revision {}: {}\n{wrote}",
        model.name,
        model.revision.as_deref().unwrap_or("unknown"),
        describe(&model)
    ));
    Ok(RegisteredModel {
        message: said,
        model: model.name,
    })
}

pub fn describe(model: &Model) -> String {
    let facts = &model.facts;
    let unknown = || "unknown".to_string();
    let params = facts
        .parameters
        .map(|p| format!("{:.1}B parameters", p as f64 / 1e9))
        .unwrap_or_else(|| "parameters unknown".into());
    let context = facts
        .context
        .map(|c| format!("{c} tokens of context"))
        .unwrap_or_else(|| "context unknown".into());
    let verbs = facts
        .verbs
        .as_ref()
        .map(|verbs| {
            verbs
                .iter()
                .map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_else(unknown);
    format!(
        "{}, {params}, {} weights{}, {context}, serves {verbs}",
        facts.architecture.clone().unwrap_or_else(unknown),
        facts.dtype.clone().unwrap_or_else(unknown),
        facts
            .quantization
            .as_ref()
            .map(|q| format!(" quantized {q}"))
            .unwrap_or_default()
    )
}

// WHY: derivatives are listed per owner: a popular model has hundreds across Hugging
// Face, and one listing cut at a page would leave out a trusted quantizer's at random.
pub async fn weight_sources(
    hub: &dyn Hub,
    model: &Model,
) -> Result<(Vec<HfRepo>, Vec<String>), String> {
    let own = read_repo(hub, &model.name, model.revision.as_deref()).await?;
    let mut sources = vec![own];
    let mut skipped = Vec::new();
    let base = hub.base().trim_end_matches('/');
    let org = model.name.split('/').next().unwrap_or_default();
    let mut candidates: Vec<String> = Vec::new();
    for owner in std::iter::once(org).chain(
        TRUSTED_QUANTIZERS
            .iter()
            .copied()
            .filter(|owner| *owner != org),
    ) {
        let listed = hub
            .get(format!(
                "{base}/api/models?author={owner}&filter=base_model:quantized:{}&limit=100",
                model.name
            ))
            .await?
            .unwrap_or_else(|| "[]".into());
        candidates.extend(
            serde_json::from_str::<Vec<serde_json::Value>>(&listed)
                .unwrap_or_default()
                .iter()
                .filter_map(|entry| {
                    entry
                        .get("id")
                        .or_else(|| entry.get("modelId"))?
                        .as_str()
                        .map(str::to_string)
                })
                .filter(|id| id.split('/').next() == Some(owner)),
        );
    }
    // WHY: a GGUF repository often names the model's own base as its base, so the base
    // filter misses it.
    let gguf = format!("{}-GGUF", model.name);
    if !candidates.contains(&gguf) {
        candidates.push(gguf);
    }
    for candidate in candidates {
        match read_repo(hub, &candidate, None).await {
            Ok(read) if read.base_candidates.contains(&model.name) => sources.push(read),
            Ok(_) => {}
            Err(why) if why.starts_with("Hugging Face has no repository") => {}
            Err(why) => skipped.push(why),
        }
    }
    Ok((sources, skipped))
}

pub async fn weight_file(
    hub: &dyn Hub,
    repo: &str,
    revision: &str,
    path: &str,
) -> Result<WeightFile, String> {
    let read = read_repo(hub, repo, Some(revision).filter(|r| !r.is_empty())).await?;
    let file = read
        .weights
        .iter()
        .find(|file| file.path == path)
        .ok_or_else(|| {
            format!(
                "{repo} at {} has no weight file {path}",
                &read.revision[..read.revision.len().min(12)]
            )
        })?;
    Ok(WeightFile {
        repo: read.repo.clone(),
        revision: read.revision.clone(),
        path: file.path.clone(),
        sha256: file.sha256.clone(),
        size: Some(file.size),
    })
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;
    use std::collections::BTreeMap;

    #[derive(Default)]
    pub struct FakeHub {
        pub bodies: BTreeMap<String, String>,
    }

    macro_rules! fixture {
        ($slug:literal) => {
            include_str!(concat!(
                "../../cairn-inference/tests/fixtures/hf/",
                $slug,
                ".api.json"
            ))
        };
        ($slug:literal, config) => {
            include_str!(concat!(
                "../../cairn-inference/tests/fixtures/hf/",
                $slug,
                ".config.json"
            ))
        };
    }

    fn revision_of(api: &str) -> String {
        serde_json::from_str::<serde_json::Value>(api).unwrap()["sha"]
            .as_str()
            .unwrap()
            .to_string()
    }

    impl FakeHub {
        pub fn add(&mut self, repo: &str, api: &str, config: Option<&str>) {
            let sha = revision_of(api);
            for revision in ["main".to_string(), sha.clone()] {
                self.bodies.insert(
                    format!("{HUGGING_FACE}/api/models/{repo}/revision/{revision}?blobs=true"),
                    api.to_string(),
                );
            }
            if let Some(config) = config {
                self.bodies.insert(
                    format!("{HUGGING_FACE}/{repo}/raw/{sha}/config.json"),
                    config.to_string(),
                );
            }
        }

        pub fn fixtures() -> Self {
            let mut hub = Self::default();
            hub.add(
                "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
                fixture!("deepseek-ai--DeepSeek-V4-Flash-Vision-Exp"),
                Some(fixture!(
                    "deepseek-ai--DeepSeek-V4-Flash-Vision-Exp",
                    config
                )),
            );
            hub.add(
                "Qwen/Qwen3.6-35B-A3B",
                fixture!("Qwen--Qwen3.6-35B-A3B"),
                Some(fixture!("Qwen--Qwen3.6-35B-A3B", config)),
            );
            hub.add(
                "nvidia/Qwen3.6-35B-A3B-NVFP4",
                fixture!("nvidia--Qwen3.6-35B-A3B-NVFP4"),
                Some(fixture!("nvidia--Qwen3.6-35B-A3B-NVFP4", config)),
            );
            hub.add(
                "Qwen/Qwen3-Embedding-4B",
                fixture!("Qwen--Qwen3-Embedding-4B"),
                Some(fixture!("Qwen--Qwen3-Embedding-4B", config)),
            );
            hub.add(
                "Qwen/Qwen3-Embedding-4B-GGUF",
                fixture!("Qwen--Qwen3-Embedding-4B-GGUF"),
                None,
            );
            hub.add(
                "mlx-community/Qwen3.6-35B-A3B-4bit",
                fixture!("mlx-community--Qwen3.6-35B-A3B-4bit"),
                Some(fixture!("mlx-community--Qwen3.6-35B-A3B-4bit", config)),
            );
            hub.add(
                "mlx-community/Qwen3-Embedding-4B-4bit-DWQ",
                fixture!("mlx-community--Qwen3-Embedding-4B-4bit-DWQ"),
                Some(fixture!(
                    "mlx-community--Qwen3-Embedding-4B-4bit-DWQ",
                    config
                )),
            );
            let listing = |owner: &str, model: &str| {
                format!("{HUGGING_FACE}/api/models?author={owner}&filter=base_model:quantized:{model}&limit=100")
            };
            hub.bodies.insert(
                listing("nvidia", "Qwen/Qwen3.6-35B-A3B"),
                r#"[{"id":"nvidia/Qwen3.6-35B-A3B-NVFP4"}]"#.into(),
            );
            hub.bodies.insert(
                listing("mlx-community", "Qwen/Qwen3.6-35B-A3B"),
                r#"[{"id":"mlx-community/Qwen3.6-35B-A3B-4bit"},{"id":"someone/Qwen3.6-35B-A3B-Q2"}]"#.into(),
            );
            hub.bodies.insert(
                listing("mlx-community", "Qwen/Qwen3-Embedding-4B"),
                r#"[{"id":"mlx-community/Qwen3-Embedding-4B-4bit-DWQ"}]"#.into(),
            );
            hub
        }
    }

    impl Hub for FakeHub {
        fn fetch(&self, url: String, _headers: Vec<(&'static str, String)>) -> Fetched<'_> {
            let body = self.bodies.get(&url).cloned();
            Box::pin(async move { Ok(body) })
        }
    }
}
