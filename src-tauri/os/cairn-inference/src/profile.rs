use std::collections::{BTreeMap, BTreeSet};

use cairn_models_types::catalog::{Modalities, VerbKind};
use serde::{Deserialize, Serialize};

use crate::inventory::ValidationError;
use crate::record::RecordSource;

crate::string_id!(InferenceProfileId);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InferenceProfile {
    pub id: InferenceProfileId,
    #[serde(default)]
    pub source: RecordSource,
    pub model: ModelRef,
    pub served_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verbs: Option<BTreeSet<VerbKind>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decide_wire: Option<DecideWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decide_measured_by: Option<cairn_models_types::decision::MeasuredBy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decide_supports_segments: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decide_supports_images: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decide_supports_post_context_adapters: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decide_segment_codecs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decide_segment_frames: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segment_packers: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modalities: Option<Modalities>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantization: Option<String>,
    #[serde(default, skip_serializing_if = "ProfileOrigin::is_authored")]
    pub origin: ProfileOrigin,
    pub engine: Engine,
    pub requirements: Requirements,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum DecideWire {
    #[default]
    #[serde(rename = "openai-chat")]
    OpenAiChat,
    #[serde(rename = "systemone")]
    SystemOne,
}

impl DecideWire {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiChat => "openai-chat",
            Self::SystemOne => "systemone",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ProfileOrigin {
    #[default]
    Authored,
    #[serde(rename_all = "camelCase")]
    Imported {
        url: String,
        commit: String,
        compose: String,
        service: String,
    },
    #[serde(rename_all = "camelCase")]
    Generated {
        // WHY: the writer stamps the run; a value in what the agent wrote is never taken.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run: Option<String>,
        model_revision: String,
        #[serde(default, alias = "template", skip_serializing_if = "Option::is_none")]
        starting_template: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sources: Vec<CitedSource>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        answers: Vec<OperatorAnswer>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CitedSource {
    pub url: String,
    #[serde(default)]
    pub title: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorAnswer {
    pub question: String,
    pub answer: String,
}

impl ProfileOrigin {
    pub fn is_authored(&self) -> bool {
        matches!(self, Self::Authored)
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Authored => "authored",
            Self::Imported { .. } => "imported",
            Self::Generated { .. } => "generated",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelRef {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub weights: Vec<WeightFile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_files: Vec<ConfigFile>,
    // WHY: skipped when unset so profiles written before the field keep their canonical
    // form, and the digests taken of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft: Option<DraftModel>,
}

impl ModelRef {
    pub fn pinned_weights(&self) -> impl Iterator<Item = &WeightFile> {
        self.weights
            .iter()
            .chain(self.draft.iter().flat_map(|draft| &draft.weights))
    }

    pub fn pinned_config_files(&self) -> impl Iterator<Item = &ConfigFile> {
        self.config_files
            .iter()
            .chain(self.draft.iter().flat_map(|draft| &draft.config_files))
    }

    pub fn repos(&self) -> BTreeSet<&str> {
        self.pinned_weights()
            .map(|weight| weight.repo.as_str())
            .chain(self.pinned_config_files().map(|file| file.repo.as_str()))
            .collect()
    }

    pub fn weights_source(&self) -> (&str, Option<&str>) {
        match self.weights.first() {
            Some(weight) => (weight.repo.as_str(), Some(weight.revision.as_str())),
            None => (self.name.as_str(), None),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DraftModel {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub weights: Vec<WeightFile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_files: Vec<ConfigFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_quant_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_size: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_mode: Option<DflashVerifyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_window_size: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DflashVerifyMode {
    Adaptive,
    Dflash,
    Off,
}

impl DflashVerifyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Adaptive => "adaptive",
            Self::Dflash => "dflash",
            Self::Off => "off",
        }
    }
}

impl DraftModel {
    pub(crate) fn source(&self) -> Option<(&str, &str)> {
        self.weights
            .first()
            .map(|weight| (weight.repo.as_str(), weight.revision.as_str()))
    }

    fn problems(&self) -> Vec<String> {
        let mut problems = Vec::new();
        if self.weights.is_empty() {
            problems.push("it pins no weight file".to_string());
        }
        if !self
            .config_files
            .iter()
            .any(|file| file.path == "config.json")
        {
            problems.push(
                "it does not pin its repository's config.json (configFiles), which oMLX reads to load it"
                    .to_string(),
            );
        }
        for (index, weight) in self.weights.iter().enumerate() {
            if let Some(problem) = weight.problem() {
                problems.push(format!("weight file {index}: {problem}"));
            }
        }
        for (index, file) in self.config_files.iter().enumerate() {
            if let Some(problem) = file.problem() {
                problems.push(format!("config file {index}: {problem}"));
            }
        }
        let sources: BTreeSet<(&str, &str)> = self
            .weights
            .iter()
            .map(|file| (file.repo.as_str(), file.revision.as_str()))
            .chain(
                self.config_files
                    .iter()
                    .map(|file| (file.repo.as_str(), file.revision.as_str())),
            )
            .collect();
        if sources.len() > 1 {
            problems.push(
                "its files come from more than one repository and revision, but oMLX loads one snapshot directory"
                    .to_string(),
            );
        }
        if self.block_size == Some(0) {
            problems.push("blockSize is a positive number of tokens".to_string());
        }
        if self.draft_window_size == Some(0) {
            problems.push("draftWindowSize is a positive number of tokens".to_string());
        }
        problems
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WeightFile {
    pub repo: String,
    pub revision: String,
    pub path: String,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

impl WeightFile {
    pub(crate) fn problem(&self) -> Option<&'static str> {
        if let Some(problem) = location_problem(&self.repo, &self.revision, &self.path) {
            return Some(problem);
        }
        if !is_sha256_hex(&self.sha256) {
            return Some("sha256 is not 64 lowercase hex digits");
        }
        None
    }
}

// WHY: the Hub states a SHA-256 only for LFS files; any other file is pinned by its git
// blob id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigFile {
    pub repo: String,
    pub revision: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_blob: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

impl ConfigFile {
    pub(crate) fn problem(&self) -> Option<&'static str> {
        if let Some(problem) = location_problem(&self.repo, &self.revision, &self.path) {
            return Some(problem);
        }
        match (&self.sha256, &self.git_blob) {
            (Some(sha256), None) if is_sha256_hex(sha256) => None,
            (None, Some(blob)) if is_lower_hex(blob, 40) => None,
            (Some(_), None) => Some("sha256 is not 64 lowercase hex digits"),
            (None, Some(_)) => Some("gitBlob is not 40 lowercase hex digits"),
            _ => Some("pin exactly one of sha256 (an LFS file) and gitBlob (any other)"),
        }
    }
}

fn location_problem(repo: &str, revision: &str, path: &str) -> Option<&'static str> {
    {
        let repo_component = |part: &str| {
            !part.is_empty()
                && part.len() <= 96
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
                && !part.starts_with(['.', '-'])
                && !part.ends_with(['.', '-'])
                && !part.contains("..")
                && !part.contains("--")
        };
        let repo_ok = repo.split_once('/').is_some_and(|(owner, name)| {
            repo_component(owner) && repo_component(name) && !name.ends_with(".git")
        });
        if !repo_ok {
            return Some("repo must be a Hugging Face owner/name using letters, digits, _, - and . (no .. or --)");
        }
    }
    if revision.is_empty()
        || !revision
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        || revision.starts_with(['.', '-'])
        || revision.ends_with('.')
        || revision.contains("..")
        || revision.ends_with(".lock")
    {
        return Some(
            "revision must be a plain ref or sha using letters, digits, _, - and . (no / or ..)",
        );
    }
    if path.is_empty()
        || path.starts_with('/')
        || path
            .chars()
            .any(|c| c.is_control() || matches!(c, '\\' | ':' | '?' | '#' | '%'))
        || path.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Some("path must be relative with no empty, . or .. segment, backslash, control character or URL/drive delimiter (: ? # %)");
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Engine {
    Container(Container),
    Native(Native),
    Command {
        start: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
}

impl Engine {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Container(_) => "container",
            Self::Native(_) => "native",
            Self::Command { .. } => "command",
        }
    }

    pub fn server(&self) -> Option<Server> {
        match self {
            Self::Container(container) => Some(container.server),
            Self::Native(native) => Some(native.server),
            Self::Command { .. } => None,
        }
    }

    pub fn args(&self) -> &[String] {
        match self {
            Self::Container(container) => &container.args,
            Self::Native(native) => &native.args,
            Self::Command { .. } => &[],
        }
    }

    pub fn args_mut(&mut self) -> Option<&mut Vec<String>> {
        match self {
            Self::Container(container) => Some(&mut container.args),
            Self::Native(native) => Some(&mut native.args),
            Self::Command { .. } => None,
        }
    }

    pub fn is_runnable_form(&self) -> bool {
        !matches!(self, Self::Command { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Native {
    pub server: Server,
    pub artifact: Artifact,
    pub program: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    // WHY: these two are skipped when unset so profiles written before the fields keep their
    // canonical form, and the digests taken of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_cache_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Artifact {
    pub url: String,
    pub version: String,
    pub sha256: String,
    pub packaging: Packaging,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Packaging {
    Archive,
    #[serde(rename_all = "camelCase")]
    Wheel {
        python: String,
        resolved_before: String,
    },
}

impl Artifact {
    pub fn file_name(&self) -> &str {
        let path = self.url.split(['?', '#']).next().unwrap_or(&self.url);
        path.rsplit('/').next().unwrap_or(path)
    }

    pub(crate) fn problem(&self) -> Option<&'static str> {
        if !is_sha256_hex(&self.sha256) {
            return Some("sha256 is not 64 lowercase hex digits");
        }
        if !self.url.starts_with("https://")
            || self
                .url
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '\'' | '"' | '\\'))
        {
            return Some(
                "url must be https, with no whitespace, quote, backslash or control character",
            );
        }
        let name = self.file_name();
        if name.is_empty()
            || name.starts_with('.')
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'+'))
        {
            return Some(
                "the url's last segment must be a file name of letters, digits, ., _, - and +",
            );
        }
        if self.version.trim().is_empty() || self.version.chars().any(char::is_control) {
            return Some("version must be the upstream release's name");
        }
        match &self.packaging {
            Packaging::Archive if !(name.ends_with(".tar.gz") || name.ends_with(".tgz")) => {
                Some("an archive artifact is a .tar.gz")
            }
            Packaging::Wheel { .. } if !name.ends_with(".whl") => {
                Some("a wheel artifact's file name ends in .whl, which uv needs to install it")
            }
            Packaging::Wheel { python, .. }
                if !python.split_once('.').is_some_and(|(major, minor)| {
                    [major, minor].iter().all(|part| {
                        !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())
                    })
                }) =>
            {
                Some("a wheel's python is a version like 3.12")
            }
            Packaging::Wheel { python, .. } if !wheel_runs_on(name, python) => Some(
                "a wheel built for one CPython (its cpXY tag) installs only on that python, so python must match it",
            ),
            Packaging::Wheel {
                resolved_before, ..
            } if !is_cutoff(resolved_before) => Some(
                "a wheel's resolvedBefore is a date (2026-10-17) or a UTC instant (2026-10-17T00:00:00Z)",
            ),
            _ => None,
        }
    }
}

fn wheel_runs_on(name: &str, python: &str) -> bool {
    let fields: Vec<&str> = name.trim_end_matches(".whl").split('-').collect();
    if fields.len() < 5 {
        return true;
    }
    let tags = fields[fields.len() - 3];
    let wanted = format!("cp{}", python.replace('.', ""));
    !tags.split('.').any(|tag| tag.starts_with("cp")) || tags.split('.').any(|tag| tag == wanted)
}

fn is_cutoff(value: &str) -> bool {
    let shape = |text: &str, pattern: &str| {
        text.len() == pattern.len()
            && text.bytes().zip(pattern.bytes()).all(|(c, p)| match p {
                b'9' => c.is_ascii_digit(),
                _ => c == p,
            })
    };
    shape(value, "9999-99-99") || shape(value, "9999-99-99T99:99:99Z")
}

impl Native {
    fn templated(&self) -> impl Iterator<Item = &str> {
        self.args
            .iter()
            .chain(self.env.values())
            .map(String::as_str)
    }

    pub(crate) fn program_problem(&self) -> Option<&'static str> {
        let segment_ok = |part: &str| {
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'+'))
        };
        if !self.program.split('/').all(segment_ok) {
            return Some("program must be a relative path of letters, digits, ., _, - and +, with no empty, . or .. segment");
        }
        match (&self.artifact.packaging, self.server) {
            (Packaging::Wheel { .. }, _) if self.program.contains('/') => {
                Some("a wheel's program is one of its console scripts, a name with no /")
            }
            (Packaging::Wheel { .. }, Server::MlxLm) if self.program != MLX_PROGRAM => {
                Some("an mlxLm server runs mlx_lm.server")
            }
            (Packaging::Archive, Server::MlxLm) => {
                Some("an mlxLm server comes as the mlx-lm wheel")
            }
            (Packaging::Wheel { .. }, Server::Omlx) if self.program != OMLX_PROGRAM => {
                Some("an omlx server runs the omlx console script")
            }
            (Packaging::Archive, Server::Omlx) => Some("an omlx server comes as an oMLX wheel"),
            (_, Server::Omlx) if self.args.first().map(String::as_str) != Some("serve") => {
                Some("an omlx server's args start with its serve subcommand")
            }
            (_, Server::Omlx)
                if OMLX_RENDERED_FLAGS
                    .iter()
                    .any(|flag| has_flag(&self.args, flag)) =>
            {
                Some("an omlx server's --model-dir, --base-path, --hf-cache and --paged-ssd-cache-* flags are Cairn's: it serves the pinned snapshot alone, by the served name, from a base path of the deployment's own, with an SSD cache bounded by diskCacheBytes")
            }
            (_, Server::Omlx)
                if OMLX_RENDERED_ENV
                    .iter()
                    .any(|key| self.env.contains_key(*key)) =>
            {
                Some("an omlx server's SSD cache place and size are Cairn's: set diskCacheBytes, not OMLX_SSD_CACHE_DIR or OMLX_SSD_CACHE_MAX_SIZE")
            }
            _ => self
                .context_problem()
                .or_else(|| self.disk_cache_problem()),
        }
    }

    fn disk_cache_problem(&self) -> Option<&'static str> {
        match self.disk_cache_bytes? {
            0 => Some("diskCacheBytes is a positive number of bytes"),
            _ if self.server != Server::Omlx => {
                Some("only an omlx server takes diskCacheBytes, the bound on its SSD prefix cache")
            }
            _ => None,
        }
    }

    fn context_problem(&self) -> Option<&'static str> {
        let context = self.context?;
        if context == 0 {
            return Some("context is a positive number of tokens");
        }
        if self.server != Server::Omlx {
            return Some("only an omlx server takes context, through its model settings; any other server's context is its flag in args");
        }
        let flagged = crate::verify::CONTEXT_FLAGS
            .iter()
            .any(|flag| has_flag(&self.args, flag));
        flagged.then_some("context is set both by context and by a flag in args; keep one")
    }
}

fn has_flag(args: &[String], flag: &str) -> bool {
    args.iter().any(|arg| {
        arg.strip_prefix(flag)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('='))
    })
}

pub(crate) const SEGMENT_UPSTREAM_FLAG: &str = "--segment-upstream-url";

fn segment_packer_origin(url: &str) -> Option<&str> {
    let origin = url.strip_suffix('/').unwrap_or(url);
    let authority = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))?;
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if !authority.ends_with(']') => (host, Some(port)),
        _ => (authority, None),
    };
    let host_ok = match host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
    {
        Some(address) => address.parse::<std::net::Ipv6Addr>().is_ok(),
        None => {
            !host.is_empty()
                && host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        }
    };
    let port_ok = port.is_none_or(|port| {
        port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok_and(|port| port != 0)
    });
    (host_ok && port_ok).then_some(origin)
}

pub const MLX_PROGRAM: &str = "mlx_lm.server";

pub const OMLX_PROGRAM: &str = "omlx";

const OMLX_RENDERED_FLAGS: [&str; 6] = [
    "--model-dir",
    "--base-path",
    "--hf-cache",
    "--no-hf-cache",
    "--paged-ssd-cache-dir",
    "--paged-ssd-cache-max-size",
];

// WHY: oMLX applies these variables over its settings file, so they would move or resize
// the SSD cache the renderer bounds.
const OMLX_RENDERED_ENV: [&str; 2] = ["OMLX_SSD_CACHE_DIR", "OMLX_SSD_CACHE_MAX_SIZE"];

// WHY: the folder is oMLX's model name, a segment of its load URL and a key of its
// settings file.
pub(crate) fn is_folder_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Container {
    pub image: String,
    pub server: Server,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<Mount>,
    #[serde(default)]
    pub host: HostOptions,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<SourcePin>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ranks: Vec<BTreeMap<String, String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Server {
    Vllm,
    LlamaCpp,
    MlxLm,
    Omlx,
}

impl Server {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Vllm => "vllm",
            Self::LlamaCpp => "llamaCpp",
            Self::MlxLm => "mlxLm",
            Self::Omlx => "omlx",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Vllm => "vLLM",
            Self::LlamaCpp => "llama.cpp",
            Self::MlxLm => "MLX",
            Self::Omlx => "oMLX",
        }
    }

    pub fn api_key_env(self) -> Option<&'static str> {
        match self {
            Self::Vllm => Some("VLLM_API_KEY"),
            Self::LlamaCpp => Some("LLAMA_API_KEY"),
            Self::Omlx => Some("OMLX_API_KEY"),
            Self::MlxLm => None,
        }
    }

    pub fn default_port(self) -> u16 {
        match self {
            Self::Vllm | Self::Omlx => 8000,
            Self::LlamaCpp => 8090,
            Self::MlxLm => 8080,
        }
    }

    pub fn is_mlx(self) -> bool {
        matches!(self, Self::MlxLm | Self::Omlx)
    }

    pub fn models_path(self) -> Option<&'static str> {
        match self {
            Self::Omlx => Some("/v1/models/status"),
            Self::Vllm => Some("/v1/models"),
            Self::LlamaCpp | Self::MlxLm => None,
        }
    }

    pub fn health_path(self) -> &'static str {
        match self {
            Self::Omlx => "/health",
            Self::Vllm | Self::LlamaCpp | Self::MlxLm => "/v1/models",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", from = "MountRecord")]
pub struct Mount {
    pub from: MountSource,
    pub to: String,
    #[serde(default)]
    pub read_only: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MountRecord {
    from: MountSource,
    to: String,
    #[serde(default)]
    read_only: bool,
}

impl From<MountRecord> for Mount {
    fn from(record: MountRecord) -> Self {
        let read_only = record.read_only || record.from == MountSource::HfCache;
        Self {
            from: record.from,
            to: record.to,
            read_only,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum MountSource {
    Source { path: String },
    HfCache,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostOptions {
    #[serde(default)]
    pub ipc_host: bool,
    #[serde(default)]
    pub network_host: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shm_size: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startup_host_ram_bytes: Option<std::num::NonZeroU64>,
    #[serde(default)]
    pub gpus: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub devices: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ulimits: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourcePin {
    pub url: String,
    pub commit: String,
}

pub const PLACEHOLDERS: &[&str] = &[
    "host",
    "port",
    "servedName",
    "model",
    "revision",
    "rank",
    "machines",
    "head.link",
    "self.link",
    "cache",
    "snapshot",
    "weights",
];

pub fn placeholders(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut found = Vec::new();
    let mut index = 0;
    while let Some(offset) = text[index..].find('{') {
        let open = index + offset;
        index = open + 1;
        if open > 0 && bytes[open - 1] == b'$' {
            continue;
        }
        let rest = &text[open + 1..];
        let Some(close) = rest.find(['{', '}']) else {
            break;
        };
        if rest.as_bytes()[close] == b'{' {
            continue;
        }
        let name = &rest[..close];
        let well_formed = name.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '.');
        if well_formed {
            found.push(name);
            index = open + 1 + close + 1;
        }
    }
    found
}

pub fn is_secret_name(name: &str) -> bool {
    const ANYWHERE: &[&str] = &[
        "SECRET",
        "SECRETS",
        "PASSWORD",
        "PASSWORDS",
        "PASSWD",
        "PASSPHRASE",
        "CREDENTIAL",
        "CREDENTIALS",
        "APIKEY",
        "APIKEYS",
        "PAT",
    ];
    let upper = name.to_ascii_uppercase();
    let words: Vec<&str> = upper.split('_').filter(|w| !w.is_empty()).collect();
    words.iter().any(|word| ANYWHERE.contains(word))
        || words
            .last()
            .is_some_and(|last| matches!(*last, "TOKEN" | "KEY" | "KEYS"))
}

// WHY: only env is read, because nothing expands env at start, while a container's args
// are shell text its own shell expands from that env.
pub fn secret_references(value: &str) -> Vec<&str> {
    let mut found = Vec::new();
    let mut rest = value;
    while let Some(at) = rest.find('$') {
        let after = &rest[at + 1..];
        if let Some(tail) = after.strip_prefix('$') {
            rest = tail;
            continue;
        }
        let body = after.strip_prefix('{').unwrap_or(after);
        let len = body
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(body.len());
        let name = &body[..len];
        if name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') && is_secret_name(name) {
            found.push(name);
        }
        rest = after;
    }
    found
}

impl Container {
    pub fn env_entries(&self) -> impl Iterator<Item = (Option<usize>, &str, &str)> {
        self.env
            .iter()
            .map(|(key, value)| (None, key.as_str(), value.as_str()))
            .chain(self.ranks.iter().enumerate().flat_map(|(rank, env)| {
                env.iter()
                    .map(move |(key, value)| (Some(rank), key.as_str(), value.as_str()))
            }))
    }

    fn templated(&self) -> impl Iterator<Item = &str> {
        self.args
            .iter()
            .map(String::as_str)
            .chain(self.env.values().map(String::as_str))
            .chain(
                self.ranks
                    .iter()
                    .flat_map(|env| env.values().map(String::as_str)),
            )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Requirements {
    pub machines: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accelerator: Option<Accelerator>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interconnect: Option<Interconnect>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<MemoryPerMachine>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Accelerator {
    pub family: AcceleratorFamily,
    pub runtime: AcceleratorRuntime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AcceleratorFamily {
    Nvidia,
    Amd,
    Apple,
}

impl AcceleratorFamily {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Nvidia => "nvidia",
            Self::Amd => "amd",
            Self::Apple => "apple",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AcceleratorRuntime {
    Cuda,
    Rocm,
    Vulkan,
    Metal,
}

impl AcceleratorRuntime {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cuda => "cuda",
            Self::Rocm => "rocm",
            Self::Vulkan => "vulkan",
            Self::Metal => "metal",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Interconnect {
    Lan,
    Rdma,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum MemoryPerMachine {
    Unified {
        system: SystemRamBytes,
    },
    Discrete {
        vram: VramBytes,
        host: SystemRamBytes,
    },
}

#[doc = "```compile_fail
use cairn_inference::{SystemRamBytes, VramBytes};
let fits = VramBytes(8 << 30) < SystemRamBytes(16 << 30);
```"]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SystemRamBytes(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VramBytes(pub u64);

pub(crate) fn is_sha256_hex(value: &str) -> bool {
    is_lower_hex(value, 64)
}

pub fn is_commit_sha(value: &str) -> bool {
    is_lower_hex(value, 40)
}

fn is_lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn is_pinned_image(image: &str) -> bool {
    image
        .rsplit_once("@sha256:")
        .is_some_and(|(name, digest)| !name.is_empty() && is_sha256_hex(digest))
}

impl InferenceProfile {
    pub fn decision_measurement(&self) -> cairn_models_types::decision::MeasuredBy {
        use cairn_models_types::decision::MeasuredBy;
        self.decide_measured_by
            .unwrap_or(match self.decide_wire.unwrap_or_default() {
                DecideWire::OpenAiChat => MeasuredBy::Logprobs,
                DecideWire::SystemOne => MeasuredBy::Native,
            })
    }

    pub fn decide_capabilities(&self) -> cairn_models_types::decision::DecideCapabilities {
        cairn_models_types::decision::DecideCapabilities {
            measured_by: self.decision_measurement(),
            supports_segments: self.decide_supports_segments.unwrap_or(false),
            supports_images: self.decide_supports_images.unwrap_or(false),
            supports_post_context_adapters: self
                .decide_supports_post_context_adapters
                .unwrap_or(false),
            segment_codecs: self.decide_segment_codecs.clone(),
            segment_frames: self.decide_segment_frames.clone(),
        }
    }

    pub fn segment_packer_origins(&self) -> Vec<String> {
        self.segment_packers
            .iter()
            .filter_map(|packer| segment_packer_origin(packer))
            .map(str::to_string)
            .collect()
    }

    pub fn problems(&self) -> Vec<ValidationError> {
        let mut problems = Vec::new();
        let profile = || self.id.clone();
        let formats = [
            (&self.decide_segment_codecs, "decideSegmentCodecs"),
            (&self.decide_segment_frames, "decideSegmentFrames"),
            (&self.segment_packers, "segmentPackers"),
        ];
        for (listed, feature) in formats {
            if !listed.is_empty() && self.decide_supports_segments != Some(true) {
                problems.push(ValidationError::DecideSegmentFormatWithoutSegments {
                    profile: profile(),
                    feature,
                });
            }
            if listed.iter().any(|value| value.trim().is_empty()) {
                problems.push(ValidationError::BlankDecideSegmentFormat {
                    profile: profile(),
                    feature,
                });
            }
        }
        let mut seen = BTreeSet::new();
        for (index, packer) in self.segment_packers.iter().enumerate() {
            if packer.trim().is_empty() {
                continue;
            }
            let problem = match segment_packer_origin(packer) {
                None => "is not an http:// or https:// origin (scheme, host and optional port, with no path)",
                Some(origin) if !seen.insert(origin.to_ascii_lowercase()) => {
                    "repeats an earlier entry"
                }
                Some(_) => continue,
            };
            problems.push(ValidationError::BadSegmentPacker {
                profile: profile(),
                index,
                problem,
            });
        }
        if !self.segment_packers.is_empty() && has_flag(self.engine.args(), SEGMENT_UPSTREAM_FLAG) {
            problems.push(ValidationError::SegmentPackersInArgs { profile: profile() });
        }
        let flags = [
            (self.decide_supports_segments, "decideSupportsSegments"),
            (self.decide_supports_images, "decideSupportsImages"),
            (
                self.decide_supports_post_context_adapters,
                "decideSupportsPostContextAdapters",
            ),
        ];
        for (claimed, feature) in flags
            .into_iter()
            .map(|(claimed, feature)| (claimed == Some(true), feature))
            .chain(formats.map(|(listed, feature)| (!listed.is_empty(), feature)))
        {
            if claimed && self.decide_wire.unwrap_or_default() != DecideWire::SystemOne {
                problems.push(ValidationError::DecideFeatureWithoutSystemOne {
                    profile: profile(),
                    feature,
                });
            }
        }
        if self.decide_supports_images == Some(true)
            && self.modalities.as_ref().is_some_and(|modalities| {
                !modalities
                    .input
                    .contains(&cairn_models_types::catalog::Modality::Image)
            })
        {
            problems.push(ValidationError::DecideImagesWithoutImageInput { profile: profile() });
        }
        if (self.decide_wire.is_some() || self.decide_measured_by.is_some())
            && !crate::served::resolve_capabilities(self, None)
                .verbs
                .contains(&VerbKind::Decide)
        {
            problems.push(ValidationError::DecideWireWithoutDecide { profile: profile() });
        }
        if self.decide_wire.unwrap_or_default() == DecideWire::OpenAiChat
            && self.decision_measurement() != cairn_models_types::decision::MeasuredBy::Logprobs
        {
            problems.push(ValidationError::NativeDecisionOverChat { profile: profile() });
        }
        if self.requirements.machines == 0 {
            problems.push(ValidationError::ProfileZeroMachines { profile: profile() });
        }
        for (index, weight) in self.model.weights.iter().enumerate() {
            if let Some(problem) = weight.problem() {
                problems.push(ValidationError::BadWeightFile {
                    profile: profile(),
                    index,
                    problem,
                });
            }
        }
        for (index, file) in self.model.config_files.iter().enumerate() {
            if let Some(problem) = file.problem() {
                problems.push(ValidationError::BadConfigFile {
                    profile: profile(),
                    index,
                    problem,
                });
            }
        }
        problems.extend(self.draft_problems().into_iter().map(|problem| {
            ValidationError::BadDraft {
                profile: profile(),
                problem,
            }
        }));
        match &self.engine {
            Engine::Container(container) => {
                problems.extend(self.container_problems(container));
            }
            Engine::Native(native) => problems.extend(self.native_problems(native)),
            Engine::Command { start, .. } => {
                if start.trim().is_empty() {
                    problems.push(ValidationError::EmptyStart { profile: profile() });
                }
            }
        }
        if !matches!(self.engine, Engine::Command { .. }) && self.model.weights.is_empty() {
            problems.push(ValidationError::UnpinnedWeights { profile: profile() });
        }
        if matches!(self.origin, ProfileOrigin::Generated { .. })
            && self.requirements.memory.is_none()
        {
            problems.push(ValidationError::GeneratedWithoutMemory { profile: profile() });
        }
        problems
    }

    pub(crate) fn draft_problems(&self) -> Vec<String> {
        let Some(draft) = &self.model.draft else {
            return Vec::new();
        };
        let mut problems = draft.problems();
        let runs_omlx =
            matches!(&self.engine, Engine::Native(native) if native.server == Server::Omlx);
        if !runs_omlx {
            problems.insert(0, "only a native omlx engine runs one".to_string());
        }
        problems
    }

    fn unknown_placeholders<'a>(
        &self,
        texts: impl Iterator<Item = &'a str>,
    ) -> impl Iterator<Item = ValidationError> + '_ {
        let mut unknown = BTreeSet::new();
        for text in texts {
            for name in placeholders(text) {
                if !PLACEHOLDERS.contains(&name) {
                    unknown.insert(name.to_string());
                }
            }
        }
        unknown
            .into_iter()
            .map(|placeholder| ValidationError::UnknownPlaceholder {
                profile: self.id.clone(),
                placeholder,
            })
    }

    fn native_problems(&self, native: &Native) -> Vec<ValidationError> {
        let profile = || self.id.clone();
        let mut problems: Vec<ValidationError> =
            [native.artifact.problem(), native.program_problem()]
                .into_iter()
                .flatten()
                .map(|problem| ValidationError::BadArtifact {
                    profile: profile(),
                    problem,
                })
                .collect();
        problems.extend(self.unknown_placeholders(native.templated()));
        for (key, value) in &native.env {
            for reference in secret_references(value) {
                problems.push(ValidationError::UnresolvedSecret {
                    profile: profile(),
                    key: key.clone(),
                    rank: None,
                    reference: reference.to_string(),
                });
            }
        }
        if self.requirements.machines > 1 {
            problems.push(ValidationError::NativeSpansMachines {
                profile: profile(),
                machines: self.requirements.machines,
            });
        }
        if native.server == Server::Omlx && !is_folder_name(&self.served_name) {
            problems.push(ValidationError::ServedNameNotAFolder {
                profile: profile(),
                served_name: self.served_name.clone(),
            });
        }
        problems
    }

    fn container_problems(&self, container: &Container) -> Vec<ValidationError> {
        let mut problems = Vec::new();
        let profile = || self.id.clone();
        if !is_pinned_image(&container.image) {
            problems.push(ValidationError::BadImageDigest {
                profile: profile(),
                image: container.image.clone(),
            });
        }
        problems.extend(self.unknown_placeholders(container.templated()));
        for (rank, key, value) in container.env_entries() {
            for reference in secret_references(value) {
                problems.push(ValidationError::UnresolvedSecret {
                    profile: profile(),
                    key: key.to_string(),
                    rank,
                    reference: reference.to_string(),
                });
            }
        }
        let machines = self.requirements.machines as usize;
        let ranks_fit = if machines > 1 {
            container.ranks.len() == machines
        } else {
            container.ranks.len() <= 1
        };
        if !ranks_fit {
            problems.push(ValidationError::RanksMismatch {
                profile: profile(),
                ranks: container.ranks.len(),
                machines: self.requirements.machines,
            });
        }
        match &container.files {
            Some(pin) if !is_commit_sha(&pin.commit) => {
                problems.push(ValidationError::BadSourceCommit {
                    profile: profile(),
                    commit: pin.commit.clone(),
                });
            }
            Some(_) => {}
            None => {
                for mount in &container.mounts {
                    if let MountSource::Source { path } = &mount.from {
                        problems.push(ValidationError::UnpinnedSourceMount {
                            profile: profile(),
                            path: path.clone(),
                        });
                    }
                }
            }
        }
        problems
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn profile(engine: Engine, weights: Vec<WeightFile>) -> InferenceProfile {
        InferenceProfile {
            decide_wire: None,
            decide_measured_by: None,
            decide_supports_segments: None,
            decide_supports_images: None,
            decide_supports_post_context_adapters: None,
            decide_segment_codecs: vec![],
            decide_segment_frames: vec![],
            segment_packers: vec![],
            id: "r".into(),
            source: RecordSource::Cairn,
            model: ModelRef {
                name: "m".into(),
                weights,
                config_files: vec![],
                draft: None,
            },
            served_name: "m".into(),
            upstream_id: None,
            verbs: None,
            modalities: None,
            quantization: None,
            origin: ProfileOrigin::Authored,
            engine,
            requirements: Requirements {
                machines: 1,
                accelerator: None,
                interconnect: None,
                memory: None,
            },
            notes: None,
        }
    }

    #[test]
    fn decide_wire_roundtrips_and_requires_effective_decide() {
        let mut profile = profile(
            Engine::Command {
                start: "./serve".into(),
                stop: None,
                description: None,
            },
            vec![],
        );
        assert_eq!(DecideWire::default(), DecideWire::OpenAiChat);
        assert!(!serde_json::to_value(&profile)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("decideWire"));
        assert!(!serde_yaml::to_string(&profile)
            .unwrap()
            .contains("decideWire"));
        for wire in [DecideWire::OpenAiChat, DecideWire::SystemOne] {
            profile.decide_wire = Some(wire);
            let json = serde_json::to_value(&profile).unwrap();
            assert_eq!(json["decideWire"], wire.as_str());
            assert_eq!(
                serde_json::from_value::<InferenceProfile>(json).unwrap(),
                profile
            );
            let yaml = serde_yaml::to_string(&profile).unwrap();
            assert_eq!(
                serde_yaml::from_str::<InferenceProfile>(&yaml).unwrap(),
                profile
            );
            assert!(profile.problems().is_empty(), "implicit conversation verbs");
            profile.verbs = Some(BTreeSet::from([VerbKind::Decide]));
            assert!(profile.problems().is_empty());
            for verb in [VerbKind::Embed, VerbKind::Session] {
                profile.verbs = Some(BTreeSet::from([verb]));
                let problems = profile.problems();
                assert_eq!(
                    problems,
                    vec![ValidationError::DecideWireWithoutDecide {
                        profile: "r".into()
                    }]
                );
                assert_eq!(
                    problems[0].to_string(),
                    "profile r declares a decision wire or measurement but does not serve decide"
                );
            }
            profile.verbs = None;
            profile.modalities = Some(Modalities {
                input: vec![cairn_models_types::catalog::Modality::Text],
                output: vec![cairn_models_types::catalog::Modality::Embeddings],
            });
            assert!(matches!(
                profile.problems().as_slice(),
                [ValidationError::DecideWireWithoutDecide { .. }]
            ));
            profile.modalities = None;
        }
        use cairn_models_types::decision::MeasuredBy;
        assert_eq!(profile.decision_measurement(), MeasuredBy::Native);
        for method in [MeasuredBy::Native, MeasuredBy::Logprobs] {
            profile.decide_measured_by = Some(method);
            assert_eq!(profile.decision_measurement(), method);
            assert!(profile.problems().is_empty());
            let yaml = serde_yaml::to_string(&profile).unwrap();
            assert!(yaml.contains(&format!("decideMeasuredBy: {}", method.as_str())));
            assert_eq!(
                serde_yaml::from_str::<InferenceProfile>(&yaml).unwrap(),
                profile
            );
        }
        profile.decide_wire = None;
        profile.decide_measured_by = Some(MeasuredBy::Native);
        assert!(matches!(
            profile.problems().as_slice(),
            [ValidationError::NativeDecisionOverChat { .. }]
        ));
        profile.decide_measured_by = Some(MeasuredBy::Logprobs);
        assert!(profile.problems().is_empty());
        profile.verbs = Some(BTreeSet::new());
        assert!(matches!(
            profile.problems().as_slice(),
            [ValidationError::DecideWireWithoutDecide { .. }]
        ));
        profile.verbs = None;
        let mut json = serde_json::to_value(&profile).unwrap();
        json["decideWire"] = serde_json::json!("unknown");
        assert!(serde_json::from_value::<InferenceProfile>(json).is_err());
    }

    #[test]
    fn decide_inputs_roundtrip_and_need_system_one() {
        use cairn_models_types::catalog::Modality;
        let mut profile = profile(
            Engine::Command {
                start: "./serve".into(),
                stop: None,
                description: None,
            },
            vec![],
        );
        let yaml = serde_yaml::to_string(&profile).unwrap();
        assert!(!yaml.contains("decideSupports"), "{yaml}");
        assert_eq!(
            profile.decide_capabilities(),
            cairn_models_types::decision::DecideCapabilities::measured(
                cairn_models_types::decision::MeasuredBy::Logprobs
            )
        );

        profile.decide_supports_segments = Some(true);
        profile.decide_supports_images = Some(true);
        profile.decide_supports_post_context_adapters = Some(true);
        let features = |problems: Vec<ValidationError>| -> Vec<&'static str> {
            problems
                .into_iter()
                .filter_map(|problem| match problem {
                    ValidationError::DecideFeatureWithoutSystemOne { feature, .. } => Some(feature),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(
            features(profile.problems()),
            [
                "decideSupportsSegments",
                "decideSupportsImages",
                "decideSupportsPostContextAdapters"
            ]
        );
        assert_eq!(
            ValidationError::DecideFeatureWithoutSystemOne {
                profile: "r".into(),
                feature: "decideSupportsSegments"
            }
            .to_string(),
            "profile r declares decideSupportsSegments, which only a systemone decide wire serves"
        );

        profile.decide_wire = Some(DecideWire::SystemOne);
        assert!(profile.problems().is_empty());
        let yaml = serde_yaml::to_string(&profile).unwrap();
        for key in [
            "decideSupportsSegments: true",
            "decideSupportsImages: true",
            "decideSupportsPostContextAdapters: true",
        ] {
            assert!(yaml.contains(key), "{yaml}");
        }
        assert_eq!(
            serde_yaml::from_str::<InferenceProfile>(&yaml).unwrap(),
            profile
        );
        let capabilities = profile.decide_capabilities();
        assert!(
            capabilities.supports_segments
                && capabilities.supports_images
                && capabilities.supports_post_context_adapters
        );

        profile.modalities = Some(Modalities {
            input: vec![Modality::Text],
            output: vec![Modality::Text],
        });
        assert_eq!(
            profile.problems(),
            [ValidationError::DecideImagesWithoutImageInput {
                profile: "r".into()
            }]
        );
        profile.modalities = Some(Modalities {
            input: vec![Modality::Text, Modality::Image],
            output: vec![Modality::Text],
        });
        assert!(profile.problems().is_empty());
    }

    #[test]
    fn segment_formats_leave_older_records_unchanged_and_need_segments() {
        let legacy = r#"{"id":"r","source":"cairn","model":{"name":"m"},"servedName":"m","decideWire":"systemone","decideSupportsSegments":true,"engine":{"kind":"command","start":"./serve"},"requirements":{"machines":1}}"#;
        let mut profile: InferenceProfile = serde_json::from_str(legacy).unwrap();
        assert_eq!(crate::verify::canonical(&profile), legacy);
        assert!(profile.problems().is_empty());

        profile.decide_segment_codecs = vec!["codec-a".into(), "codec-b".into()];
        profile.decide_segment_frames = vec!["frame/1".into()];
        assert!(profile.problems().is_empty());
        let yaml = serde_yaml::to_string(&profile).unwrap();
        assert!(
            yaml.contains("decideSegmentCodecs:") && yaml.contains("decideSegmentFrames:"),
            "{yaml}"
        );
        assert_eq!(
            serde_yaml::from_str::<InferenceProfile>(&yaml).unwrap(),
            profile
        );
        let capabilities = profile.decide_capabilities();
        assert_eq!(capabilities.segment_codecs, ["codec-a", "codec-b"]);
        assert_eq!(capabilities.segment_frames, ["frame/1"]);

        let problems = |profile: &InferenceProfile| -> Vec<String> {
            profile.problems().iter().map(ToString::to_string).collect()
        };
        let mut blank = profile.clone();
        blank.decide_segment_codecs.push("  ".into());
        blank.decide_segment_frames = vec![String::new()];
        assert_eq!(
            problems(&blank),
            [
                "profile r lists a blank entry in decideSegmentCodecs",
                "profile r lists a blank entry in decideSegmentFrames"
            ]
        );
        let mut unsegmented = profile.clone();
        unsegmented.decide_supports_segments = None;
        assert_eq!(
            problems(&unsegmented),
            [
                "profile r declares decideSegmentCodecs without decideSupportsSegments: true",
                "profile r declares decideSegmentFrames without decideSupportsSegments: true"
            ]
        );
        profile.decide_wire = None;
        let refused = problems(&profile).join("\n");
        for feature in ["decideSegmentCodecs", "decideSegmentFrames"] {
            assert!(
                refused.contains(&format!(
                    "declares {feature}, which only a systemone decide wire serves"
                )),
                "{refused}"
            );
        }
    }

    #[test]
    fn segment_packers_roundtrip_and_refuse_what_cairn_cannot_reach() {
        let mut profile = profile(
            Engine::Native(Native {
                server: Server::Omlx,
                artifact: Artifact {
                    url: "https://example.com/omlx-1.0-py3-none-any.whl".into(),
                    version: "1.0".into(),
                    sha256: SHA.into(),
                    packaging: Packaging::Wheel {
                        python: "3.12".into(),
                        resolved_before: "2026-12-01".into(),
                    },
                },
                program: OMLX_PROGRAM.into(),
                args: vec!["serve".into()],
                env: BTreeMap::new(),
                context: None,
                disk_cache_bytes: None,
            }),
            vec![weight(SHA)],
        );
        profile.decide_wire = Some(DecideWire::SystemOne);
        profile.decide_supports_segments = Some(true);
        let accepted = |profile: &InferenceProfile| -> Vec<String> {
            profile
                .problems()
                .iter()
                .map(ToString::to_string)
                .filter(|problem| problem.contains("segment") || problem.contains("Packers"))
                .collect()
        };
        assert!(!serde_yaml::to_string(&profile)
            .unwrap()
            .contains("segmentPackers"));

        profile.segment_packers = vec![
            "http://10.20.20.40:8010".into(),
            "https://sp2.lan/".into(),
            "http://[fd00::1]:8010".into(),
        ];
        assert_eq!(accepted(&profile), Vec::<String>::new());
        assert_eq!(
            profile.segment_packer_origins(),
            [
                "http://10.20.20.40:8010",
                "https://sp2.lan",
                "http://[fd00::1]:8010"
            ]
        );
        let yaml = serde_yaml::to_string(&profile).unwrap();
        assert!(yaml.contains("segmentPackers:"), "{yaml}");
        assert_eq!(
            serde_yaml::from_str::<InferenceProfile>(&yaml).unwrap(),
            profile
        );

        for bad in [
            "10.20.20.40:8010",
            "ftp://sp1",
            "http://",
            "http://sp1:0",
            "http://sp1:+80",
            "http://sp1:70000",
            "http://sp1/v1",
            "http://sp1//",
            "http://sp1?a=b",
            "http://sp1#a",
            "http://sp1,http://sp2",
            "http://user:secret@sp1",
            "http://sp 1",
            "http://sp1
",
            " http://sp1",
        ] {
            let mut refused = profile.clone();
            refused.segment_packers = vec!["http://ok:1".into(), bad.into()];
            assert_eq!(
                accepted(&refused),
                ["profile r's segmentPackers entry 2 is not an http:// or https:// origin (scheme, host and optional port, with no path)"],
                "{bad:?}"
            );
        }
        let mut repeated = profile.clone();
        repeated.segment_packers = vec!["http://sp1:8010".into(), "http://SP1:8010/".into()];
        assert_eq!(
            accepted(&repeated),
            ["profile r's segmentPackers entry 2 repeats an earlier entry"]
        );
        let mut blank = profile.clone();
        blank.segment_packers.push(" ".into());
        assert_eq!(
            accepted(&blank),
            ["profile r lists a blank entry in segmentPackers"]
        );
        let mut unsegmented = profile.clone();
        unsegmented.decide_supports_segments = None;
        assert_eq!(
            accepted(&unsegmented),
            ["profile r declares segmentPackers without decideSupportsSegments: true"]
        );
        let mut chat = profile.clone();
        chat.decide_wire = None;
        assert!(accepted(&chat).contains(
            &"profile r declares segmentPackers, which only a systemone decide wire serves".into()
        ));

        for args in [
            vec!["--segment-upstream-url", "http://sp1:8010"],
            vec!["--segment-upstream-url=http://sp1:8010"],
        ] {
            let mut both = profile.clone();
            both.engine
                .args_mut()
                .unwrap()
                .extend(args.into_iter().map(String::from));
            assert_eq!(
                accepted(&both),
                ["profile r sets segmentPackers and --segment-upstream-url in its engine's args; keep segmentPackers"]
            );
            both.segment_packers.clear();
            assert_eq!(accepted(&both), Vec::<String>::new());
        }
    }

    fn weight(sha256: &str) -> WeightFile {
        WeightFile {
            repo: "org/model".into(),
            revision: "abc123".into(),
            path: "model.gguf".into(),
            sha256: sha256.into(),
            size: None,
        }
    }

    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

    fn container(image: String) -> Container {
        Container {
            image,
            server: Server::Vllm,
            entrypoint: None,
            args: vec![],
            env: BTreeMap::new(),
            mounts: vec![],
            host: HostOptions::default(),
            files: None,
            ranks: vec![],
        }
    }

    #[test]
    fn a_container_must_be_pinned_by_digest_and_pin_its_weights() {
        let tagged = profile(
            Engine::Container(container("ghcr.io/org/server:latest".into())),
            vec![weight(SHA)],
        );
        assert!(matches!(
            tagged.problems().as_slice(),
            [ValidationError::BadImageDigest { .. }]
        ));

        let unweighted = profile(
            Engine::Container(container(format!("ghcr.io/org/server@sha256:{SHA}"))),
            vec![],
        );
        assert!(matches!(
            unweighted.problems().as_slice(),
            [ValidationError::UnpinnedWeights { .. }]
        ));

        let pinned = profile(
            Engine::Container(container(format!("ghcr.io/org/server@sha256:{SHA}"))),
            vec![weight(SHA)],
        );
        assert_eq!(pinned.problems(), vec![]);
    }

    #[test]
    fn placeholders_are_braced_names_and_json_is_not_one() {
        assert_eq!(placeholders("{{port}}"), vec!["port"]);
        assert!(placeholders("--node-rank ${NODE_RANK} ${HEADLESS:+--headless} ${A}").is_empty());
        assert_eq!(placeholders("${A}{port}"), vec!["port"]);
    }

    #[test]
    fn secret_names_are_tokens_keys_and_passwords_not_counts() {
        for name in [
            "HF_TOKEN",
            "VLLM_API_KEY",
            "DSPARK_API_KEYS",
            "AWS_SECRET_ACCESS_KEY",
            "hf_token",
        ] {
            assert!(is_secret_name(name), "{name}");
        }
        for name in [
            "MAX_NUM_BATCHED_TOKENS",
            "LONG_PREFILL_TOKEN_THRESHOLD",
            "HF_HOME",
        ] {
            assert!(!is_secret_name(name), "{name}");
        }
    }

    #[test]
    fn secret_references_follow_compose_and_skip_escapes_and_other_names() {
        assert_eq!(
            secret_references("Bearer ${VLLM_API_KEY:-${FALLBACK_TOKEN}}"),
            vec!["VLLM_API_KEY", "FALLBACK_TOKEN"]
        );
        assert!(secret_references("$${HF_TOKEN} and $$HF_TOKEN").is_empty());
        assert!(secret_references("${HF_HOME}/x $HOME cost $5 $").is_empty());
        assert!(secret_references("${MAX_NUM_BATCHED_TOKENS}").is_empty());
    }

    #[test]
    fn a_container_env_reading_a_secret_nothing_fills_is_refused_by_name_only() {
        let mut engine = container(format!("ghcr.io/org/server@sha256:{SHA}"));
        engine.args = vec![
            "bash".into(),
            "-c".into(),
            "serve --key ${VLLM_API_KEY}".into(),
        ];
        engine.env.insert("HF_TOKEN".into(), "${HF_TOKEN}".into());
        engine.env.insert("HF_HOME".into(), "$${HF_HOME}".into());
        engine.ranks = vec![
            BTreeMap::new(),
            BTreeMap::from([("AUTH".to_string(), "Bearer $PEER_TOKEN".to_string())]),
        ];
        let mut gang = profile(Engine::Container(engine.clone()), vec![weight(SHA)]);
        gang.requirements.machines = 2;
        let problems = gang.problems();
        assert_eq!(
            problems,
            vec![
                ValidationError::UnresolvedSecret {
                    profile: "r".into(),
                    key: "HF_TOKEN".into(),
                    rank: None,
                    reference: "HF_TOKEN".into(),
                },
                ValidationError::UnresolvedSecret {
                    profile: "r".into(),
                    key: "AUTH".into(),
                    rank: Some(1),
                    reference: "PEER_TOKEN".into(),
                },
            ]
        );

        engine.env.remove("HF_TOKEN");
        engine.ranks[1].insert("AUTH".into(), "none".into());
        gang.engine = Engine::Container(engine);
        assert_eq!(gang.problems(), vec![]);
    }

    #[test]
    fn a_container_is_refused_for_unknown_placeholders_ranks_and_unpinned_sources() {
        let mut engine = container(format!("ghcr.io/org/server@sha256:{SHA}"));
        engine.args = vec!["--port".into(), "{port}".into(), "{gpuCount}".into()];
        engine.env.insert("A".into(), "{nope}".into());
        engine.mounts.push(Mount {
            from: MountSource::Source {
                path: "patches".into(),
            },
            to: "/opt/patches".into(),
            read_only: true,
        });
        engine.ranks = vec![BTreeMap::new()];
        let mut gang = profile(Engine::Container(engine.clone()), vec![weight(SHA)]);
        gang.requirements.machines = 2;

        engine.files = Some(SourcePin {
            url: "https://github.com/o/r".into(),
            commit: "f3d7645".into(),
        });
        engine.args = vec!["{port}".into()];
        engine.env.clear();
        engine.ranks = vec![BTreeMap::new(), BTreeMap::new()];
        gang.engine = Engine::Container(engine.clone());
        assert!(matches!(
            gang.problems().as_slice(),
            [ValidationError::BadSourceCommit { .. }]
        ));
        engine.files.as_mut().unwrap().commit = COMMIT.into();
        gang.engine = Engine::Container(engine);
        assert_eq!(gang.problems(), vec![]);
    }

    fn llama_metal() -> Native {
        Native {
            server: Server::LlamaCpp,
            artifact: Artifact {
                url: "https://github.com/ggml-org/llama.cpp/releases/download/b12283/llama-b12283-bin-macos-arm64.tar.gz".into(),
                version: "b12283".into(),
                sha256: SHA.into(),
                packaging: Packaging::Archive,
            },
            program: "llama-b12283/llama-server".into(),
            args: vec!["-m".into(), "{weights}".into(), "--port".into(), "{port}".into()],
            env: BTreeMap::new(),
            context: None,
            disk_cache_bytes: None,
        }
    }

    fn mlx() -> Native {
        Native {
            server: Server::MlxLm,
            artifact: Artifact {
                url: "https://files.pythonhosted.org/packages/d1/4f/000eefdeb41388782b47e7f39904cf2d9e7e49a60df5e172097c358dba8e/mlx_lm-0.32.2-py3-none-any.whl".into(),
                version: "0.32.2".into(),
                sha256: SHA.into(),
                packaging: Packaging::Wheel {
                    python: "3.12".into(),
                    resolved_before: "2026-10-17T00:00:00Z".into(),
                },
            },
            program: MLX_PROGRAM.into(),
            args: vec!["--model".into(), "{snapshot}".into()],
            env: BTreeMap::new(),
            context: None,
            disk_cache_bytes: None,
        }
    }

    fn omlx() -> Native {
        Native {
            server: Server::Omlx,
            artifact: Artifact {
                url: "https://github.com/jundot/omlx/releases/download/v0.8.4/omlx-0.8.4-cp312-cp312-macosx_15_0_universal2.whl".into(),
                version: "0.8.4".into(),
                sha256: SHA.into(),
                packaging: Packaging::Wheel {
                    python: "3.12".into(),
                    resolved_before: "2026-11-23T00:00:00Z".into(),
                },
            },
            program: OMLX_PROGRAM.into(),
            args: ["serve", "--host", "{host}", "--port", "{port}", "--headless"]
                .map(String::from)
                .to_vec(),
            env: BTreeMap::new(),
            context: None,
            disk_cache_bytes: None,
        }
    }

    #[test]
    fn only_an_omlx_engine_takes_context_and_never_beside_a_flag() {
        let said = |native: Native| -> Vec<String> {
            let mut profile = profile(Engine::Native(native), vec![weight(SHA)]);
            profile.served_name = "Inkling-2-Mini".into();
            profile.problems().iter().map(ToString::to_string).collect()
        };
        let with = |mut native: Native, context: u64| {
            native.context = Some(context);
            native
        };
        assert_eq!(said(with(omlx(), 131_072)), Vec::<String>::new());
        let refused = |native: Native, why: &str| {
            let problems = said(native);
            assert!(
                problems.iter().any(|problem| problem.contains(why)),
                "{problems:?}"
            );
        };
        refused(with(omlx(), 0), "positive number of tokens");
        refused(with(mlx(), 131_072), "only an omlx server takes context");
        refused(
            with(llama_metal(), 131_072),
            "only an omlx server takes context",
        );
        let mut flagged = with(omlx(), 131_072);
        flagged
            .args
            .extend(["--max-model-len".into(), "8192".into()]);
        refused(flagged, "keep one");
        let mut flagged = with(omlx(), 131_072);
        flagged.args.push("--ctx-size=8192".into());
        refused(flagged, "keep one");
    }

    #[test]
    fn a_profile_that_sets_no_context_serializes_as_before_the_field() {
        let profile = profile(Engine::Native(omlx()), vec![weight(SHA)]);
        let json = serde_json::to_string(&profile).unwrap();
        assert!(!json.contains("\"context\""), "{json}");
        assert!(!json.contains("diskCacheBytes"), "{json}");
        let mut set = profile.clone();
        let Engine::Native(native) = &mut set.engine else {
            unreachable!()
        };
        native.context = Some(131_072);
        let json = serde_json::to_string(&set).unwrap();
        assert!(json.contains("\"context\":131072"), "{json}");
        assert_eq!(
            serde_json::from_str::<InferenceProfile>(&json).unwrap(),
            set
        );
    }

    fn draft() -> DraftModel {
        DraftModel {
            weights: vec![weight(SHA)],
            config_files: vec![ConfigFile {
                repo: "org/model".into(),
                revision: "abc123".into(),
                path: "config.json".into(),
                sha256: None,
                git_blob: Some(COMMIT.into()),
                size: None,
            }],
            draft_quant_enabled: Some(false),
            block_size: Some(8),
            verify_mode: Some(DflashVerifyMode::Adaptive),
            draft_window_size: None,
        }
    }

    fn drafted(engine: Engine, draft: DraftModel) -> InferenceProfile {
        let mut profile = profile(engine, vec![weight(SHA)]);
        profile.model.draft = Some(draft);
        profile
    }

    #[test]
    fn a_draft_round_trips_and_a_profile_without_one_serializes_as_before_the_field() {
        let plain = profile(Engine::Native(omlx()), vec![weight(SHA)]);
        assert_eq!(
            serde_json::to_string(&plain.model).unwrap(),
            format!(
                r#"{{"name":"m","weights":[{{"repo":"org/model","revision":"abc123","path":"model.gguf","sha256":"{SHA}"}}]}}"#
            )
        );
        let drafted = drafted(Engine::Native(omlx()), draft());
        assert_eq!(drafted.problems(), vec![]);
        let yaml = serde_yaml::to_string(&drafted).unwrap();
        for line in [
            "draftQuantEnabled: false",
            "blockSize: 8",
            "verifyMode: adaptive",
        ] {
            assert!(yaml.contains(line), "{yaml}");
        }
        assert!(!yaml.contains("draftWindowSize"), "{yaml}");
        assert_eq!(
            serde_yaml::from_str::<InferenceProfile>(&yaml).unwrap(),
            drafted
        );
        let off = yaml.replace("verifyMode: adaptive", "verifyMode: off");
        assert_eq!(
            serde_yaml::from_str::<InferenceProfile>(&off)
                .unwrap()
                .model
                .draft
                .unwrap()
                .verify_mode,
            Some(DflashVerifyMode::Off)
        );
        let unknown = yaml.replace("verifyMode: adaptive", "verifyMode: ddtree");
        let error = serde_yaml::from_str::<InferenceProfile>(&unknown).unwrap_err();
        assert!(error.to_string().contains("ddtree"), "{error}");
    }

    #[test]
    fn a_draft_is_refused_off_omlx_and_when_it_is_not_one_pinned_snapshot() {
        let refused = |engine: Engine, draft: DraftModel, why: &str| {
            let said: Vec<String> = drafted(engine, draft)
                .problems()
                .iter()
                .map(ToString::to_string)
                .collect();
            assert!(
                matches!(said.as_slice(), [only] if only.contains("draft model") && only.contains(why)),
                "{why}: {said:?}"
            );
        };
        let image = format!("ghcr.io/org/server@sha256:{SHA}");
        for engine in [
            Engine::Native(mlx()),
            Engine::Native(llama_metal()),
            Engine::Container(container(image)),
            Engine::Command {
                start: "./start.sh".into(),
                stop: None,
                description: None,
            },
        ] {
            refused(engine, draft(), "only a native omlx engine");
        }
        type Change = fn(&mut DraftModel);
        let cases: [(Change, &str); 9] = [
            (|draft| draft.weights.clear(), "pins no weight file"),
            (|draft| draft.config_files.clear(), "config.json"),
            (
                |draft| draft.config_files[0].path = "tokenizer.json".into(),
                "config.json",
            ),
            (
                |draft| draft.weights[0].sha256 = "short".into(),
                "weight file 0: sha256",
            ),
            (
                |draft| draft.config_files[0].git_blob = Some("short".into()),
                "config file 0: gitBlob",
            ),
            (
                |draft| draft.config_files[0].repo = "org/other".into(),
                "more than one repository",
            ),
            (
                |draft| draft.weights[0].revision = "def456".into(),
                "more than one repository",
            ),
            (|draft| draft.block_size = Some(0), "blockSize"),
            (|draft| draft.draft_window_size = Some(0), "draftWindowSize"),
        ];
        for (change, why) in cases {
            let mut changed = draft();
            change(&mut changed);
            refused(Engine::Native(omlx()), changed, why);
        }
    }

    #[test]
    fn an_omlx_engine_is_its_wheel_s_serve_on_cairn_s_model_folder() {
        let said = |native: Native, served: &str| -> Vec<String> {
            let mut profile = profile(Engine::Native(native), vec![weight(SHA)]);
            profile.served_name = served.into();
            profile.problems().iter().map(ToString::to_string).collect()
        };
        assert_eq!(
            said(omlx(), "DeepSeek-V4.1-Flash-1017"),
            Vec::<String>::new()
        );
        assert!(wheel_runs_on(
            "omlx-0.8.4-cp311.cp312-cp312-macosx_15_0_universal2.whl",
            "3.12"
        ));
        assert!(wheel_runs_on("mlx_lm-0.32.2-py3-none-any.whl", "3.13"));
    }

    #[test]
    fn malformed_shas_are_refused() {
        let mut engine = llama_metal();
        engine.artifact.sha256 = SHA.to_uppercase();
        let native = profile(Engine::Native(engine), vec![weight("short")]);
        let problems = native.problems();
        assert!(problems.iter().any(|p| matches!(
            p,
            ValidationError::BadArtifact {
                problem: "sha256 is not 64 lowercase hex digits",
                ..
            }
        )));
        assert!(problems
            .iter()
            .any(|p| matches!(p, ValidationError::BadWeightFile { index: 0, .. })));
    }

    #[test]
    fn the_native_form_round_trips_through_yaml() {
        let profile = profile(Engine::Native(mlx()), vec![weight(SHA)]);
        let yaml = serde_yaml::to_string(&profile).unwrap();
        assert!(yaml.contains("kind: native"), "{yaml}");
        assert!(yaml.contains("server: mlxLm"), "{yaml}");
        assert!(yaml.contains("kind: wheel"), "{yaml}");
        assert!(yaml.contains("resolvedBefore:"), "{yaml}");
        assert_eq!(
            serde_yaml::from_str::<InferenceProfile>(&yaml).unwrap(),
            profile
        );
    }

    #[test]
    fn a_command_profile_may_pin_no_weights() {
        let command = profile(
            Engine::Command {
                start: "./start.sh".into(),
                stop: None,
                description: None,
            },
            vec![],
        );
        assert_eq!(command.problems(), vec![]);
    }

    #[test]
    fn the_container_form_round_trips_through_yaml() {
        let mut engine = container(format!("ghcr.io/org/server@sha256:{SHA}"));
        engine.server = Server::LlamaCpp;
        engine.entrypoint = Some(vec![]);
        engine.mounts.push(Mount {
            from: MountSource::HfCache,
            to: "/root/.cache/huggingface".into(),
            read_only: true,
        });
        engine.host.gpus = true;
        let mut generated = profile(Engine::Container(engine), vec![weight(SHA)]);
        generated.origin = ProfileOrigin::Generated {
            run: Some("cairn://p/cairn/9/1/workflow".into()),
            model_revision: "abc".into(),
            starting_template: Some("llamacpp-vulkan".into()),
            sources: vec![CitedSource {
                url: "https://github.com/ggml-org/llama.cpp".into(),
                title: "llama.cpp".into(),
            }],
            answers: vec![OperatorAnswer {
                question: "Quantization".into(),
                answer: "q8_0".into(),
            }],
        };
        generated.quantization = Some("q8_0".into());
        let yaml = serde_yaml::to_string(&generated).unwrap();
        assert!(yaml.contains("kind: container"), "{yaml}");
        assert!(yaml.contains("server: llamaCpp"), "{yaml}");
        assert!(yaml.contains("kind: hfCache"), "{yaml}");
        assert!(yaml.contains("modelRevision: abc"), "{yaml}");
        assert!(yaml.contains("startingTemplate: llamacpp-vulkan"), "{yaml}");
        assert_eq!(
            serde_yaml::from_str::<InferenceProfile>(&yaml).unwrap(),
            generated
        );
    }

    #[test]
    fn a_profile_the_template_matcher_wrote_still_loads_as_generated_with_no_run() {
        let origin: ProfileOrigin =
            serde_yaml::from_str("kind: generated\ntemplate: llamacpp-cuda\nmodelRevision: abc\n")
                .unwrap();
        assert_eq!(
            origin,
            ProfileOrigin::Generated {
                run: None,
                model_revision: "abc".into(),
                starting_template: Some("llamacpp-cuda".into()),
                sources: vec![],
                answers: vec![],
            }
        );
    }
}
