use std::collections::{BTreeMap, BTreeSet};

use cairn_models_types::catalog::{Modalities, Modality, VerbKind};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::model::ModelFacts;
use crate::profile::{is_commit_sha, is_sha256_hex, ConfigFile};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WeightFormat {
    Safetensors,
    Gguf,
    Mlx,
}

impl WeightFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Safetensors => "safetensors",
            Self::Gguf => "gguf",
            Self::Mlx => "mlx",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HfFile {
    pub path: String,
    pub sha256: String,
    pub size: u64,
}

impl HfFile {
    pub fn format(&self) -> Option<WeightFormat> {
        if self.path.ends_with(".safetensors") {
            Some(WeightFormat::Safetensors)
        } else if self.path.ends_with(".gguf") {
            Some(WeightFormat::Gguf)
        } else {
            None
        }
    }

    pub fn gguf_quantization(&self) -> Option<String> {
        let stem = self.name().strip_suffix(".gguf")?;
        let (stem, _) = split_shard(stem);
        quant_label(stem)
    }

    pub fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(&self.path)
    }

    pub fn role(&self) -> FileRole {
        let name = self.name().to_ascii_lowercase();
        if name.starts_with("mmproj") {
            FileRole::Projector
        } else if name.starts_with("mtp-")
            || name.starts_with("dflash-")
            || name.starts_with("eagle")
            || name.contains("draft")
        {
            FileRole::DraftHead
        } else if name.contains("imatrix") {
            FileRole::Other
        } else {
            FileRole::Weights
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum FileRole {
    Weights,
    Projector,
    DraftHead,
    Other,
}

fn split_shard(stem: &str) -> (&str, Option<(u32, u32)>) {
    let digits = |s: &str| s.len() == 5 && s.bytes().all(|b| b.is_ascii_digit());
    let Some((rest, count)) = stem.rsplit_once("-of-") else {
        return (stem, None);
    };
    let Some((base, index)) = rest.rsplit_once('-') else {
        return (stem, None);
    };
    if !digits(count) || !digits(index) {
        return (stem, None);
    }
    match (index.parse(), count.parse()) {
        (Ok(index), Ok(count)) => (base, Some((index, count))),
        _ => (stem, None),
    }
}

fn quant_label(stem: &str) -> Option<String> {
    let tail = stem.rsplit(['-', '.']).next()?;
    let lower = tail.to_ascii_lowercase();
    let known = lower.starts_with('q')
        || lower.starts_with("iq")
        || lower.starts_with("tq")
        || lower.starts_with("mxfp4")
        || matches!(lower.as_str(), "f16" | "bf16" | "f32");
    known.then_some(lower)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WeightSource {
    pub key: String,
    pub repo: String,
    pub revision: String,
    pub format: WeightFormat,
    pub quantization: String,
    pub files: Vec<HfFile>,
    pub config_files: Vec<ConfigFile>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub mapped: Vec<String>,
}

impl WeightSource {
    pub fn bytes(&self) -> u64 {
        self.files.iter().map(|f| f.size).sum()
    }

    pub fn mapped_bytes(&self) -> u64 {
        self.files
            .iter()
            .filter(|f| self.mapped.contains(&f.path))
            .map(|f| f.size)
            .sum()
    }

    pub fn resident_bytes(&self) -> u64 {
        self.bytes() - self.mapped_bytes()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuxiliaryFile {
    pub repo: String,
    pub revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantization: Option<String>,
    pub file: HfFile,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoFiles {
    pub sources: Vec<WeightSource>,
    pub projectors: Vec<AuxiliaryFile>,
    pub draft_heads: Vec<AuxiliaryFile>,
    pub other: Vec<AuxiliaryFile>,
}

impl RepoFiles {
    pub fn source(&self, key: &str) -> Option<&WeightSource> {
        self.sources.iter().find(|source| source.key == key)
    }

    pub fn projector_for(&self, source: &WeightSource) -> Option<&AuxiliaryFile> {
        let beside: Vec<&AuxiliaryFile> = self
            .projectors
            .iter()
            .filter(|p| p.repo == source.repo && p.revision == source.revision)
            .collect();
        let at = |quant: &str| {
            beside
                .iter()
                .copied()
                .find(|p| p.quantization.as_deref() == Some(quant))
        };
        at(&source.quantization)
            .or_else(|| at("bf16"))
            .or_else(|| at("f16"))
            .or_else(|| at("f32"))
            .or_else(|| beside.first().copied())
    }
}

pub fn classify(repos: &[HfRepo], model_dtype: Option<&str>) -> RepoFiles {
    let mut files = RepoFiles::default();
    for repo in repos {
        let aux = |file: &HfFile| AuxiliaryFile {
            repo: repo.repo.clone(),
            revision: repo.revision.clone(),
            quantization: file.gguf_quantization(),
            file: file.clone(),
        };
        let mut sources: Vec<WeightSource> = Vec::new();
        let safetensors: Vec<HfFile> = repo
            .weights_of(WeightFormat::Safetensors)
            .filter(|file| file.role() == FileRole::Weights)
            .cloned()
            .collect();
        if !safetensors.is_empty() {
            let mapped = if repo.mlx {
                safetensors
                    .iter()
                    .filter(|file| repo.lookup_tables.contains(&file.path))
                    .map(|file| file.path.clone())
                    .collect()
            } else {
                Vec::new()
            };
            let quantization = repo
                .facts
                .quantization
                .clone()
                .or_else(|| repo.facts.dtype.as_deref().map(crate::fit::dtype_label))
                .or_else(|| model_dtype.map(crate::fit::dtype_label))
                .unwrap_or_else(|| "unknown".into());
            sources.push(WeightSource {
                key: String::new(),
                repo: repo.repo.clone(),
                revision: repo.revision.clone(),
                format: if repo.mlx {
                    WeightFormat::Mlx
                } else {
                    WeightFormat::Safetensors
                },
                quantization,
                files: safetensors,
                config_files: repo.config_files.clone(),
                mapped,
            });
        }
        let mut groups: BTreeMap<String, Vec<(u32, u32, &HfFile)>> = BTreeMap::new();
        for file in repo.weights_of(WeightFormat::Gguf) {
            match file.role() {
                FileRole::Projector => files.projectors.push(aux(file)),
                FileRole::DraftHead => files.draft_heads.push(aux(file)),
                FileRole::Other => files.other.push(aux(file)),
                FileRole::Weights => {
                    let path = file.path.strip_suffix(".gguf").unwrap_or(&file.path);
                    let (base, shard) = split_shard(path);
                    let (index, count) = shard.unwrap_or((1, 1));
                    groups
                        .entry(base.to_string())
                        .or_default()
                        .push((index, count, file));
                }
            }
        }
        for (base, mut shards) in groups {
            shards.sort_by_key(|(index, _, _)| *index);
            let count = shards[0].1;
            let complete = shards.len() as u32 == count
                && shards
                    .iter()
                    .enumerate()
                    .all(|(i, (index, total, _))| *index == i as u32 + 1 && *total == count);
            if !complete {
                files
                    .other
                    .extend(shards.iter().map(|(_, _, file)| aux(file)));
                continue;
            }
            let stem = base.rsplit('/').next().unwrap_or(&base);
            sources.push(WeightSource {
                key: String::new(),
                repo: repo.repo.clone(),
                revision: repo.revision.clone(),
                format: WeightFormat::Gguf,
                quantization: quant_label(stem).unwrap_or_else(|| stem.to_ascii_lowercase()),
                files: shards
                    .into_iter()
                    .map(|(_, _, file)| file.clone())
                    .collect(),
                config_files: Vec::new(),
                mapped: Vec::new(),
            });
        }
        let mut seen: BTreeMap<String, usize> = BTreeMap::new();
        for source in &sources {
            *seen.entry(source.quantization.clone()).or_default() += 1;
        }
        for mut source in sources {
            let label = if seen[&source.quantization] > 1 {
                let first = source.files[0]
                    .path
                    .strip_suffix(".gguf")
                    .unwrap_or(&source.files[0].path);
                split_shard(first.rsplit('/').next().unwrap_or(first))
                    .0
                    .to_ascii_lowercase()
            } else {
                source.quantization.clone()
            };
            source.key = format!("{}@{label}", source.repo);
            files.sources.push(source);
        }
    }
    files
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HfRepo {
    pub repo: String,
    pub revision: String,
    pub facts: ModelFacts,
    pub gated: bool,
    pub weights: Vec<HfFile>,
    pub config_files: Vec<ConfigFile>,
    pub base_candidates: Vec<String>,
    pub mlx: bool,
    pub lookup_tables: BTreeSet<String>,
}

impl HfRepo {
    pub fn is_derivative(&self) -> bool {
        !self.base_candidates.is_empty()
    }

    pub fn weights_of(&self, format: WeightFormat) -> impl Iterator<Item = &HfFile> {
        self.weights
            .iter()
            .filter(move |file| file.format() == Some(format))
    }
}

pub fn is_config_file(path: &str) -> bool {
    [".json", ".txt", ".model", ".tiktoken", ".jinja"]
        .iter()
        .any(|extension| path.ends_with(extension))
}

pub const SAFETENSORS_INDEX: &str = "model.safetensors.index.json";

pub fn is_lookup_table(tensor: &str) -> bool {
    tensor.contains(".engram.embed.")
}

pub fn lookup_table_shards(index: &str) -> Result<BTreeSet<String>, String> {
    let index: Value = serde_json::from_str(index)
        .map_err(|error| format!("{SAFETENSORS_INDEX} is not JSON: {error}"))?;
    let map = index
        .get("weight_map")
        .and_then(Value::as_object)
        .ok_or_else(|| format!("{SAFETENSORS_INDEX} has no weight_map"))?;
    let mut only_tables: BTreeMap<&str, bool> = BTreeMap::new();
    for (tensor, file) in map {
        let file = file
            .as_str()
            .ok_or_else(|| format!("{SAFETENSORS_INDEX} names no file for {tensor}"))?;
        let table = is_lookup_table(tensor);
        only_tables
            .entry(file)
            .and_modify(|all| *all &= table)
            .or_insert(table);
    }
    Ok(only_tables
        .into_iter()
        .filter(|(_, all)| *all)
        .map(|(file, _)| file.to_string())
        .collect())
}

const QUANT_SUFFIXES: &[&str] = &[
    "-GGUF",
    "-NVFP4",
    "-FP8",
    "-FP8-Dynamic",
    "-AWQ",
    "-GPTQ",
    "-GPTQ-Int4",
    "-GPTQ-Int8",
    "-MLX",
    "-4bit",
    "-8bit",
];

pub fn listed_base(repo: &str, tags: &[&str]) -> Option<String> {
    if let Some(base) = tags
        .iter()
        .find_map(|tag| tag.strip_prefix("base_model:quantized:"))
    {
        return Some(base.to_string());
    }
    if tags.iter().any(|tag| {
        tag.strip_prefix("base_model:")
            .is_some_and(|rest| rest.split_once(':').is_some())
    }) {
        return None;
    }
    QUANT_SUFFIXES
        .iter()
        .find_map(|suffix| repo.strip_suffix(suffix))
        .map(str::to_string)
}

pub fn build_label(repo: &str) -> Option<String> {
    let name = repo.rsplit('/').next().unwrap_or(repo);
    let mut quantization: Option<String> = None;
    let mut format: Option<&str> = None;
    for token in name.split('-').rev() {
        let lower = token.to_ascii_lowercase();
        match lower.as_str() {
            "gguf" => format = format.or(Some("GGUF")),
            "mlx" => format = format.or(Some("MLX")),
            _ if quantization.is_none() && is_quant_token(&lower) => quantization = Some(lower),
            _ => {}
        }
    }
    match (quantization, format) {
        (Some(quantization), Some(format)) => Some(format!("{quantization} {format}")),
        (Some(quantization), None) => Some(quantization),
        (None, Some(format)) => Some(format.to_string()),
        (None, None) => None,
    }
}

// WHY: a GGUF type token must carry a digit, because model names start with q too (Qwen3).
fn is_quant_token(lower: &str) -> bool {
    let gguf = ["iq", "tq", "q"].iter().any(|prefix| {
        lower
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_digit()))
    });
    let bits = lower
        .strip_suffix("bit")
        .is_some_and(|bits| !bits.is_empty() && bits.bytes().all(|b| b.is_ascii_digit()));
    gguf || bits
        || matches!(
            lower,
            "nvfp4"
                | "mxfp4"
                | "mxfp8"
                | "fp8"
                | "fp4"
                | "awq"
                | "gptq"
                | "int4"
                | "int8"
                | "bf16"
                | "fp16"
                | "f16"
        )
}

pub fn pipeline_modalities(pipeline: &str) -> Option<Modalities> {
    serves(pipeline, false).map(|(_, modalities)| modalities)
}

pub fn parse(api: &str, config: Option<&str>) -> Result<HfRepo, String> {
    let api: Value = serde_json::from_str(api)
        .map_err(|error| format!("the Hugging Face answer is not JSON: {error}"))?;
    let config: Option<Value> = match config {
        None => None,
        Some(text) => Some(
            serde_json::from_str(text)
                .map_err(|error| format!("config.json is not JSON: {error}"))?,
        ),
    };
    let repo = api
        .get("id")
        .and_then(Value::as_str)
        .ok_or("the Hugging Face answer names no repository id")?
        .to_string();
    let revision = api
        .get("sha")
        .and_then(Value::as_str)
        .filter(|sha| is_commit_sha(sha))
        .ok_or_else(|| format!("the Hugging Face answer for {repo} names no revision sha"))?
        .to_string();
    let gated = match api.get("gated") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => false,
        Some(_) => true,
    };
    let weights: Vec<HfFile> = api
        .get("siblings")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|sibling| {
            let path = sibling.get("rfilename")?.as_str()?.to_string();
            let lfs = sibling.get("lfs")?;
            let sha256 = lfs.get("sha256")?.as_str()?.to_string();
            let size = lfs.get("size")?.as_u64()?;
            let file = HfFile { path, sha256, size };
            (file.format().is_some() && is_sha256_hex(&file.sha256)).then_some(file)
        })
        .collect();
    let config_files: Vec<ConfigFile> = api
        .get("siblings")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|sibling| {
            let path = sibling.get("rfilename")?.as_str()?;
            if !is_config_file(path) {
                return None;
            }
            let lfs = sibling.get("lfs");
            let sha256 = lfs
                .and_then(|lfs| lfs.get("sha256")?.as_str())
                .map(str::to_string);
            let file = ConfigFile {
                repo: repo.clone(),
                revision: revision.clone(),
                path: path.to_string(),
                git_blob: match sha256 {
                    Some(_) => None,
                    None => Some(sibling.get("blobId")?.as_str()?.to_string()),
                },
                sha256,
                size: sibling.get("size").and_then(Value::as_u64),
            };
            file.problem().is_none().then_some(file)
        })
        .collect();

    let tags: Vec<&str> = api
        .get("tags")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let quantized_tags: Vec<String> = tags
        .iter()
        .filter_map(|tag| tag.strip_prefix("base_model:quantized:"))
        .map(str::to_string)
        .collect();
    let is_gguf = api.get("gguf").is_some_and(|g| !g.is_null())
        || weights
            .iter()
            .any(|w| w.format() == Some(WeightFormat::Gguf));
    let mlx =
        api.get("library_name").and_then(Value::as_str) == Some("mlx") || tags.contains(&"mlx");
    let config_quantization = config.as_ref().and_then(|config| {
        if mlx {
            mlx_quantization_label(config.get("quantization")?)
        } else {
            config
                .get("quantization_config")
                .and_then(quantization_label)
        }
    });

    // WHY: the stripped name comes first because a GGUF embedder's repo tags its base's
    // base (Qwen3-Embedding's GGUF names Qwen3-4B-Base), not the embedder.
    let mut base_candidates = Vec::new();
    let quantized = is_gguf || !quantized_tags.is_empty();
    if quantized {
        if let Some(stripped) = QUANT_SUFFIXES
            .iter()
            .find_map(|suffix| repo.strip_suffix(suffix))
        {
            base_candidates.push(stripped.to_string());
        }
        for base in &quantized_tags {
            if !base_candidates.contains(base) {
                base_candidates.push(base.clone());
            }
        }
    }

    let mut facts = match &config {
        Some(config) => facts_of_config(config),
        None => ModelFacts::default(),
    };
    facts.quantization = config_quantization;
    if let Some(gguf) = api.get("gguf").filter(|g| !g.is_null()) {
        facts.model_type = facts
            .model_type
            .or_else(|| gguf.get("architecture")?.as_str().map(str::to_string));
        facts.context = facts
            .context
            .or_else(|| gguf.get("context_length")?.as_u64());
        facts.parameters = facts.parameters.or_else(|| gguf.get("total")?.as_u64());
    }
    facts.parameters = api
        .get("safetensors")
        .and_then(|st| st.get("total"))
        .and_then(Value::as_u64)
        .or(facts.parameters);
    let pipeline = api
        .get("pipeline_tag")
        .and_then(Value::as_str)
        .or_else(|| api.get("cardData")?.get("pipeline_tag")?.as_str());
    let has_vision = config.as_ref().is_some_and(|config| {
        config.get("vision_config").is_some() || config.get("vision_dim").is_some()
    });
    if let Some((verbs, modalities)) = pipeline.and_then(|tag| serves(tag, has_vision)) {
        facts.verbs = Some(verbs);
        facts.modalities = Some(modalities);
    }

    Ok(HfRepo {
        repo,
        revision,
        facts,
        gated,
        weights,
        config_files,
        base_candidates,
        mlx,
        lookup_tables: BTreeSet::new(),
    })
}

fn mlx_quantization_label(quantization: &Value) -> Option<String> {
    match quantization.get("mode").and_then(Value::as_str) {
        None | Some("affine") => {
            let bits = quantization.get("bits")?.as_u64()?;
            Some(format!("{bits}bit"))
        }
        Some(mode) => Some(mode.to_ascii_lowercase()),
    }
}

fn serves(pipeline: &str, has_vision: bool) -> Option<(BTreeSet<VerbKind>, Modalities)> {
    match pipeline {
        "text-generation" | "image-text-to-text" => {
            let mut input = vec![Modality::Text];
            if pipeline == "image-text-to-text" || has_vision {
                input.push(Modality::Image);
            }
            Some((
                BTreeSet::from([VerbKind::Complete, VerbKind::Session]),
                Modalities {
                    input,
                    output: vec![Modality::Text],
                },
            ))
        }
        "feature-extraction" | "sentence-similarity" => Some((
            BTreeSet::from([VerbKind::Embed]),
            Modalities {
                input: vec![Modality::Text],
                output: vec![Modality::Embeddings],
            },
        )),
        _ => None,
    }
}

fn uint(config: &Value, key: &str) -> Option<u32> {
    config
        .get(key)?
        .as_u64()
        .and_then(|value| u32::try_from(value).ok())
}

fn facts_of_config(config: &Value) -> ModelFacts {
    let text = config.get("text_config").unwrap_or(config);
    let architecture = config
        .get("architectures")
        .and_then(Value::as_array)
        .and_then(|list| list.first())
        .and_then(Value::as_str)
        .map(str::to_string);
    let model_type = config
        .get("model_type")
        .and_then(Value::as_str)
        .map(str::to_string);
    let dtype = [text, config]
        .iter()
        .find_map(|c| {
            c.get("torch_dtype")
                .or_else(|| c.get("dtype"))
                .and_then(Value::as_str)
        })
        .map(str::to_string);
    let layers = uint(text, "num_hidden_layers");
    let attention_heads = uint(text, "num_attention_heads");
    let mut facts = ModelFacts {
        architecture,
        model_type,
        dtype,
        context: ["max_position_embeddings", "model_max_length"]
            .iter()
            .find_map(|key| text.get(key)?.as_u64()),
        layers,
        attention_heads,
        ..ModelFacts::default()
    };
    // WHY: compressed or sparse attention has no cache formula; the engine's measured cache
    // decides the context.
    let compressed = text.get("compress_ratios").is_some() || text.get("index_topk").is_some();
    if compressed {
        return facts;
    }
    if let (Some(rank), Some(rope)) = (uint(text, "kv_lora_rank"), uint(text, "qk_rope_head_dim")) {
        facts.kv_lora_rank = Some(rank);
        facts.rope_head_dim = Some(rope);
        return facts;
    }
    facts.kv_heads = uint(text, "num_key_value_heads").or(attention_heads);
    facts.head_dim = uint(text, "head_dim").or_else(|| {
        let hidden = uint(text, "hidden_size")?;
        Some(hidden / attention_heads.filter(|h| *h > 0)?)
    });
    if let Some(kinds) = layer_kinds(text, layers) {
        let visits_of = |wanted: LayerKind| {
            kinds
                .iter()
                .zip(0..)
                .filter(|(kind, _)| **kind == wanted)
                .fold(0u32, |sum, (_, layer)| {
                    sum.saturating_add(layer_visits(text, layer))
                })
        };
        facts.kv_layers = Some(visits_of(LayerKind::Full));
        let windowed = visits_of(LayerKind::Sliding);
        let window = uint(text, "sliding_window").or_else(|| uint(text, "sliding_window_size"));
        if let Some(window) = window.filter(|_| windowed > 0) {
            facts.window_layers = Some(windowed);
            facts.sliding_window = Some(window);
        }
    }
    facts
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LayerKind {
    Full,
    Sliding,
    Other,
}

const MAX_LAYERS: u32 = 4096;

fn layer_kinds(text: &Value, layers: Option<u32>) -> Option<Vec<LayerKind>> {
    if let Some(types) = text.get("layer_types").and_then(Value::as_array) {
        return Some(
            types
                .iter()
                .map(|kind| match kind.as_str() {
                    Some("full_attention" | "hybrid") => LayerKind::Full,
                    Some("sliding_attention" | "hybrid_sliding") => LayerKind::Sliding,
                    _ => LayerKind::Other,
                })
                .collect(),
        );
    }
    let layers = 0..layers.filter(|layers| *layers <= MAX_LAYERS)?;
    if let Some(local) = text.get("local_layer_ids").and_then(Value::as_array) {
        let local: BTreeSet<u64> = local.iter().filter_map(Value::as_u64).collect();
        return Some(
            layers
                .map(|layer| match local.contains(&u64::from(layer)) {
                    true => LayerKind::Sliding,
                    false => LayerKind::Full,
                })
                .collect(),
        );
    }
    if let Some(interval) = uint(text, "full_attention_interval").filter(|every| *every > 0) {
        return Some(
            layers
                .map(|layer| match (layer + 1) % interval {
                    0 => LayerKind::Full,
                    _ => LayerKind::Other,
                })
                .collect(),
        );
    }
    text.get("loop_config")?.as_object()?;
    Some(layers.map(|_| LayerKind::Full).collect())
}

// WHY: an engine keeps a separate cache for each pass of a looped layer.
fn layer_visits(text: &Value, layer: u32) -> u32 {
    let looped = || {
        let config = text.get("loop_config")?;
        let core = uint(config, "core_start")?..uint(config, "core_end")?;
        let passes = uint(text, "loop_num_passes").or_else(|| uint(config, "num_passes"))?;
        core.contains(&layer).then_some(passes)
    };
    looped().unwrap_or(1)
}

fn quantization_label(config: &Value) -> Option<String> {
    let method = config.get("quant_method").and_then(Value::as_str)?;
    let text = config.to_string().to_ascii_uppercase();
    let label = match method {
        "modelopt" | "compressed-tensors" if text.contains("NVFP4") => "nvfp4".to_string(),
        "modelopt" if text.contains("FP8") => "fp8".to_string(),
        "fp8" => "fp8".to_string(),
        other => other.to_ascii_lowercase(),
    };
    Some(label)
}

#[cfg(test)]
mod tests {
    use super::*;

    macro_rules! fixture {
        ($slug:literal) => {
            include_str!(concat!("../tests/fixtures/hf/", $slug, ".api.json"))
        };
        ($slug:literal, config) => {
            include_str!(concat!("../tests/fixtures/hf/", $slug, ".config.json"))
        };
    }

    fn read(api: &str, config: Option<&str>) -> HfRepo {
        parse(api, config).unwrap()
    }

    #[test]
    fn deepseek_v4_reads_as_fp8_with_compressed_attention_left_unknown() {
        let repo = read(
            fixture!("deepseek-ai--DeepSeek-V4-Flash-Vision-Exp"),
            Some(fixture!(
                "deepseek-ai--DeepSeek-V4-Flash-Vision-Exp",
                config
            )),
        );
        assert_eq!(repo.repo, "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp");
        assert_eq!(repo.revision, "6821d6ad3681a4b137b066b76094fa82ebd0a380");
        assert!(!repo.is_derivative());
        let facts = &repo.facts;
        assert_eq!(facts.architecture.as_deref(), Some("DeepseekV4ForCausalLM"));
        assert_eq!(facts.quantization.as_deref(), Some("fp8"));
        assert_eq!(facts.context, Some(1_048_576));
        assert_eq!(facts.parameters, Some(304_646_824_126));
        assert_eq!(facts.layers, Some(43));
        assert_eq!(facts.attention_heads, Some(64));
        assert_eq!(facts.kv_elements_per_token(), None, "compressed attention");
        assert_eq!(
            facts.verbs,
            Some(BTreeSet::from([VerbKind::Complete, VerbKind::Session]))
        );
        assert_eq!(
            facts.modalities.as_ref().unwrap().input,
            vec![Modality::Text, Modality::Image]
        );
        let safetensors = repo.weights_of(WeightFormat::Safetensors).count();
        assert!(safetensors > 40, "{safetensors}");
        assert!(repo.weights.iter().all(|w| w.size > 0));
    }

    #[test]
    fn the_text_only_deepseek_reads_text_in_text_out() {
        let repo = read(
            fixture!("deepseek-ai--DeepSeek-V4-Flash"),
            Some(fixture!("deepseek-ai--DeepSeek-V4-Flash", config)),
        );
        assert_eq!(repo.facts.modalities.unwrap().input, vec![Modality::Text]);
    }

    #[test]
    fn qwen36_reads_its_text_config_and_its_hybrid_kv_layers() {
        let repo = read(
            fixture!("Qwen--Qwen3.6-35B-A3B"),
            Some(fixture!("Qwen--Qwen3.6-35B-A3B", config)),
        );
        let facts = &repo.facts;
        assert_eq!(facts.dtype.as_deref(), Some("bfloat16"));
        assert_eq!(facts.quantization, None);
        assert_eq!(facts.context, Some(262_144));
        assert_eq!(facts.layers, Some(40));
        assert_eq!(facts.kv_layers, Some(10));
        assert_eq!(facts.kv_heads, Some(2));
        assert_eq!(facts.head_dim, Some(256));
        assert_eq!(facts.kv_elements_per_token(), Some(10 * 2 * 256 * 2));
        assert!(!repo.is_derivative());
    }

    #[test]
    fn inkling_counts_every_loop_pass_and_its_sliding_windows() {
        let mut config: Value =
            serde_json::from_str(fixture!("thinkingmachines--Inkling-2-Mini", config)).unwrap();
        let facts = facts_of_config(&config);
        assert_eq!(facts.layers, Some(24));
        assert_eq!(facts.context, Some(1_048_576));
        assert_eq!(facts.kv_layers, Some(8));
        assert_eq!(facts.window_layers, Some(40));
        assert_eq!(facts.sliding_window, Some(1024));
        assert_eq!(facts.kv_elements_per_token(), Some(8 * 8 * 128 * 2));
        assert_eq!(facts.window_elements(), Some(40 * 8 * 128 * 2 * 1024));

        config["text_config"]["loop_num_passes"] = serde_json::json!(1);
        let once = facts_of_config(&config);
        assert_eq!((once.kv_layers, once.window_layers), (Some(4), Some(20)));
    }

    #[test]
    fn layer_types_name_the_sliding_layers_and_an_unused_window_is_no_fact() {
        let read = |text: &str| facts_of_config(&serde_json::from_str(text).unwrap());
        let mixed = read(
            r#"{"num_hidden_layers":3,"num_attention_heads":4,"head_dim":8,"sliding_window":512,
                "layer_types":["sliding_attention","full_attention","linear_attention"]}"#,
        );
        assert_eq!(mixed.kv_layers, Some(1));
        assert_eq!(mixed.window_layers, Some(1));
        assert_eq!(mixed.sliding_window, Some(512));

        let unused = read(
            r#"{"num_hidden_layers":3,"num_attention_heads":4,"head_dim":8,"sliding_window":512}"#,
        );
        assert_eq!(
            (
                unused.kv_layers,
                unused.window_layers,
                unused.sliding_window
            ),
            (None, None, None)
        );
    }

    #[test]
    fn a_listing_entry_names_its_base_by_tag_else_by_its_quantized_name() {
        let tagged = [
            "gguf",
            "base_model:thinkingmachines/Inkling-2-Mini",
            "base_model:quantized:thinkingmachines/Inkling-2-Mini",
        ];
        assert_eq!(
            listed_base("unsloth/Inkling-2-Mini-GGUF", &tagged).as_deref(),
            Some("thinkingmachines/Inkling-2-Mini")
        );
        assert_eq!(
            listed_base("someone/Inkling-2-Mini-GGUF", &["gguf"]).as_deref(),
            Some("someone/Inkling-2-Mini"),
            "untagged: the suffix is stripped"
        );
        let adapter = ["gguf", "base_model:adapter:thinkingmachines/Inkling-2-Mini"];
        assert_eq!(
            listed_base("AtomicChat/Inkling-2-Mini-Uncensored-GGUF", &adapter),
            None,
            "an adapter is a model of its own, even as a GGUF"
        );
        assert_eq!(
            listed_base("thinkingmachines/Inkling-2-Mini", &["8-bit"]),
            None
        );
    }

    #[test]
    fn a_build_s_name_says_its_quantization_and_format() {
        assert_eq!(
            build_label("mlx-community/Qwen3.6-35B-A3B-4bit").as_deref(),
            Some("4bit")
        );
        assert_eq!(
            build_label("lmstudio/Inkling-2-Mini-MLX-8bit").as_deref(),
            Some("8bit MLX")
        );
        assert_eq!(
            build_label("someone/Qwen3-8B-Q4_K_M-GGUF").as_deref(),
            Some("q4_k_m GGUF")
        );
        assert_eq!(
            build_label("unsloth/Inkling-2-Mini-GGUF").as_deref(),
            Some("GGUF")
        );
        assert_eq!(
            build_label("nvidia/Qwen3.6-35B-A3B-NVFP4").as_deref(),
            Some("nvfp4")
        );
        assert_eq!(
            build_label("Qwen/Qwen3-Embedding-4B"),
            None,
            "Qwen3 is a name"
        );
    }

    #[test]
    fn the_nvfp4_build_is_a_derivative_of_qwen36() {
        let repo = read(
            fixture!("nvidia--Qwen3.6-35B-A3B-NVFP4"),
            Some(fixture!("nvidia--Qwen3.6-35B-A3B-NVFP4", config)),
        );
        assert_eq!(
            repo.base_candidates,
            vec!["nvidia/Qwen3.6-35B-A3B", "Qwen/Qwen3.6-35B-A3B"]
        );
        assert_eq!(repo.facts.quantization.as_deref(), Some("nvfp4"));
    }

    #[test]
    fn the_embedder_serves_embed_and_is_not_a_derivative_of_its_base() {
        let repo = read(
            fixture!("Qwen--Qwen3-Embedding-4B"),
            Some(fixture!("Qwen--Qwen3-Embedding-4B", config)),
        );
        assert!(!repo.is_derivative(), "a finetune is a model of its own");
        assert_eq!(repo.facts.verbs, Some(BTreeSet::from([VerbKind::Embed])));
        assert_eq!(
            repo.facts.modalities.as_ref().unwrap().output,
            vec![Modality::Embeddings]
        );
        assert_eq!(repo.facts.context, Some(40_960));
        assert_eq!(repo.facts.kv_elements_per_token(), Some(36 * 8 * 128 * 2));
    }

    #[test]
    fn the_gguf_repo_names_the_embedder_first_and_its_files_carry_their_quant() {
        let repo = read(fixture!("Qwen--Qwen3-Embedding-4B-GGUF"), None);
        assert_eq!(repo.base_candidates[0], "Qwen/Qwen3-Embedding-4B");
        let q8 = repo
            .weights_of(WeightFormat::Gguf)
            .find(|w| w.gguf_quantization().as_deref() == Some("q8_0"))
            .unwrap();
        assert_eq!(
            q8.sha256,
            "b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d"
        );
        assert_eq!(repo.facts.context, Some(40_960));
        let quants: Vec<String> = repo
            .weights
            .iter()
            .filter_map(HfFile::gguf_quantization)
            .collect();
        assert_eq!(
            quants,
            vec!["q4_k_m", "q5_0", "q5_k_m", "q6_k", "q8_0", "f16"]
        );
    }

    #[test]
    fn split_shards_are_one_source_and_auxiliary_files_are_never_a_source() {
        let repo = read(fixture!("bartowski--Qwen_Qwen3.6-35B-A3B-GGUF"), None);
        let files = classify(std::slice::from_ref(&repo), None);
        let bf16 = files
            .source("bartowski/Qwen_Qwen3.6-35B-A3B-GGUF@bf16")
            .expect("the bf16 shards are one source");
        assert_eq!(bf16.files.len(), 2);
        assert!(bf16.files[0].path.ends_with("-bf16-00001-of-00002.gguf"));
        assert!(bf16.files[1].path.ends_with("-bf16-00002-of-00002.gguf"));
        assert_eq!(bf16.bytes(), 39_753_375_712 + 31_312_565_824);
        assert_eq!(
            bf16.files[0].gguf_quantization().as_deref(),
            Some("bf16"),
            "a shard's quantization is read past its shard suffix"
        );
        assert!(files.other.iter().any(|f| f.file.path.contains("imatrix")));
    }

    #[test]
    fn the_live_case_draft_heads_and_projectors_are_not_the_model() {
        let repo = read(fixture!("ggml-org--Qwen3.6-35B-A3B-GGUF"), None);
        assert!(repo
            .base_candidates
            .contains(&"Qwen/Qwen3.6-35B-A3B".to_string()));
        let files = classify(std::slice::from_ref(&repo), None);
        let keys: Vec<&str> = files.sources.iter().map(|s| s.key.as_str()).collect();
        assert_eq!(
            keys,
            vec![
                "ggml-org/Qwen3.6-35B-A3B-GGUF@bf16",
                "ggml-org/Qwen3.6-35B-A3B-GGUF@q4_k_m",
                "ggml-org/Qwen3.6-35B-A3B-GGUF@q8_0",
            ]
        );
        assert_eq!(
            files
                .source("ggml-org/Qwen3.6-35B-A3B-GGUF@bf16")
                .unwrap()
                .bytes(),
            69_376_637_248
        );
        let drafts: Vec<&str> = files
            .draft_heads
            .iter()
            .map(|f| f.file.path.as_str())
            .collect();
        assert_eq!(drafts.len(), 5, "{drafts:?}");
        assert!(drafts.contains(&"mtp-Qwen3.6-35B-A3B-BF16.gguf"));
        assert!(drafts.contains(&"dflash-Qwen3.6-35B-A3B-Q8_0.gguf"));
        let projectors: Vec<(&str, Option<&str>)> = files
            .projectors
            .iter()
            .map(|f| (f.file.path.as_str(), f.quantization.as_deref()))
            .collect();
        assert_eq!(
            projectors,
            vec![
                ("mmproj-Qwen3.6-35B-A3B-BF16.gguf", Some("bf16")),
                ("mmproj-Qwen3.6-35B-A3B-Q8_0.gguf", Some("q8_0")),
            ]
        );
        let projector_of = |key: &str| {
            files
                .projector_for(files.source(key).unwrap())
                .map(|p| p.file.path.as_str())
        };
        assert_eq!(
            projector_of("ggml-org/Qwen3.6-35B-A3B-GGUF@q8_0"),
            Some("mmproj-Qwen3.6-35B-A3B-Q8_0.gguf"),
            "the projector at the weights' precision"
        );
        assert_eq!(
            projector_of("ggml-org/Qwen3.6-35B-A3B-GGUF@q4_k_m"),
            Some("mmproj-Qwen3.6-35B-A3B-BF16.gguf"),
            "else bf16"
        );
    }

    #[test]
    fn single_file_ggufs_and_safetensors_classify_as_before() {
        let own = read(
            fixture!("Qwen--Qwen3-Embedding-4B"),
            Some(fixture!("Qwen--Qwen3-Embedding-4B", config)),
        );
        let gguf = read(fixture!("Qwen--Qwen3-Embedding-4B-GGUF"), None);
        let files = classify(&[own, gguf], None);
        let mut keys: Vec<&str> = files.sources.iter().map(|s| s.key.as_str()).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                "Qwen/Qwen3-Embedding-4B-GGUF@f16",
                "Qwen/Qwen3-Embedding-4B-GGUF@q4_k_m",
                "Qwen/Qwen3-Embedding-4B-GGUF@q5_0",
                "Qwen/Qwen3-Embedding-4B-GGUF@q5_k_m",
                "Qwen/Qwen3-Embedding-4B-GGUF@q6_k",
                "Qwen/Qwen3-Embedding-4B-GGUF@q8_0",
                "Qwen/Qwen3-Embedding-4B@bf16",
            ]
        );
        let q8 = files.source("Qwen/Qwen3-Embedding-4B-GGUF@q8_0").unwrap();
        assert_eq!(q8.files.len(), 1);
        assert_eq!(q8.files[0].path, "Qwen3-Embedding-4B-Q8_0.gguf");
        assert_eq!(q8.bytes(), 4_279_660_224);
        assert!(files.projectors.is_empty() && files.draft_heads.is_empty());
    }

    #[test]
    fn a_safetensors_source_pins_its_config_files_by_lfs_hash_or_git_blob() {
        let repo = read(
            include_str!("../tests/fixtures/hf/Qwen--Qwen3-Embedding-4B.api.json"),
            Some(include_str!(
                "../tests/fixtures/hf/Qwen--Qwen3-Embedding-4B.config.json"
            )),
        );
        let paths: Vec<&str> = repo.config_files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(
            paths,
            vec![
                "1_Pooling/config.json",
                "config.json",
                "config_sentence_transformers.json",
                "generation_config.json",
                "merges.txt",
                "model.safetensors.index.json",
                "modules.json",
                "tokenizer.json",
                "tokenizer_config.json",
                "vocab.json",
            ],
            "no README, .gitattributes or weights"
        );
        let by_path = |path: &str| repo.config_files.iter().find(|f| f.path == path).unwrap();
        let config = by_path("config.json");
        assert_eq!(
            config.git_blob.as_deref(),
            Some("8b4b87fc69023e7a224eb6563753aaf3223d8b98")
        );
        assert_eq!(config.sha256, None);
        assert_eq!(config.revision, repo.revision);
        let tokenizer = by_path("tokenizer.json");
        assert_eq!(
            tokenizer.sha256.as_deref(),
            Some("83cdf8c3a34f68862319cb1810ee7b1e2c0a44e0864ae930194ddb76bb7feb8d")
        );
        assert_eq!(tokenizer.git_blob, None, "an LFS file is pinned by content");
    }

    #[test]
    fn an_incomplete_shard_set_is_not_a_source() {
        let file = |path: &str| HfFile {
            path: path.into(),
            sha256: "0".repeat(64),
            size: 1,
        };
        let repo = HfRepo {
            repo: "a/b-GGUF".into(),
            revision: "0".repeat(40),
            facts: ModelFacts::default(),
            gated: false,
            weights: vec![
                file("m-Q8_0-00001-of-00003.gguf"),
                file("m-Q8_0-00002-of-00003.gguf"),
            ],
            config_files: vec![],
            base_candidates: vec![],
            mlx: false,
            lookup_tables: BTreeSet::new(),
        };
        let files = classify(&[repo], None);
        assert!(files.sources.is_empty());
        assert_eq!(files.other.len(), 2);
    }

    #[test]
    fn an_mlx_community_repo_is_mlx_weights_labelled_by_its_quantization() {
        let repo = read(
            fixture!("mlx-community--Qwen3.6-35B-A3B-4bit"),
            Some(fixture!("mlx-community--Qwen3.6-35B-A3B-4bit", config)),
        );
        assert!(repo.mlx);
        assert!(repo
            .base_candidates
            .contains(&"Qwen/Qwen3.6-35B-A3B".to_string()));
        assert_eq!(
            repo.facts.quantization.as_deref(),
            Some("4bit"),
            "its quantization, not its checkpoint's bf16"
        );
        let files = classify(std::slice::from_ref(&repo), Some("bfloat16"));
        let source = files
            .source("mlx-community/Qwen3.6-35B-A3B-4bit@4bit")
            .unwrap();
        assert_eq!(source.format, WeightFormat::Mlx);
        assert_eq!(source.files.len(), 4);
        assert_eq!(
            source.bytes(),
            5_288_196_018 + 5_368_472_749 + 5_368_324_139 + 4_377_211_365
        );
        assert!(
            source
                .config_files
                .iter()
                .any(|file| file.path == "tokenizer.json" && file.sha256.is_some()),
            "MLX reads its tokenizer beside the weights"
        );

        let mode = |text: &str| mlx_quantization_label(&serde_json::from_str(text).unwrap());
        assert_eq!(
            mode(r#"{"group_size":32,"bits":4,"mode":"mxfp4"}"#).as_deref(),
            Some("mxfp4")
        );
    }

    #[test]
    fn a_gated_repo_and_a_broken_answer_say_so() {
        let gated = r#"{"id":"meta-llama/Llama-4","sha":"0123456789abcdef0123456789abcdef01234567","gated":"manual","siblings":[]}"#;
        assert!(read(gated, None).gated);
        assert!(parse("{", None).unwrap_err().contains("not JSON"));
        assert!(parse(r#"{"id":"a/b","sha":"main"}"#, None)
            .unwrap_err()
            .contains("no revision sha"));
    }
}
