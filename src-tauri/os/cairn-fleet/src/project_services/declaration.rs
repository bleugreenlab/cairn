use cairn_codec::objects::{ObjectReadError, ObjectStore, TreeEntryKind};
use cairn_common::executor_protocol::ExecutorSelector;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

pub const MANIFEST_FILE: &str = "service.yaml";
pub const DEFAULT_ENTRY: &str = "main.ts";

pub const DEFAULT_MEMORY_MB: u32 = 256;
pub const DEFAULT_CONCURRENCY: u32 = 8;
pub const DEFAULT_CALL_TIMEOUT_SECONDS: u32 = 30;
pub const MAX_CALL_TIMEOUT_SECONDS: u32 = 3600;
const MAX_CONCURRENCY: u32 = 64;
const MAX_MEMORY_MB: u32 = 8 * 1024;

pub const MIN_SCHEDULE_EVERY_MS: i64 = 5 * 60 * 1_000;
pub const MAX_SCHEDULE_EVERY_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const MAX_SCHEDULE_ENTRIES: usize = 16;
pub const DEFAULT_IDLE_STOP_AFTER: Duration = Duration::from_secs(5 * 60);
const MIN_IDLE_STOP_AFTER: Duration = Duration::from_secs(60);
const MAX_IDLE_STOP_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

// WHY: Leave room under the executor's runtime asset limits for the SDK.
const MAX_PACKAGE_FILES: usize = 128;
const MAX_PACKAGE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StartPolicy {
    #[default]
    OnDemand,
    Launch,
}

impl StartPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            StartPolicy::OnDemand => "on_demand",
            StartPolicy::Launch => "launch",
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ServiceExecutor {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    os: Option<String>,
    #[serde(default)]
    required_toolchains: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ServiceLimitsManifest {
    #[serde(default)]
    memory_mb: Option<u32>,
    #[serde(default)]
    concurrency: Option<u32>,
    #[serde(default)]
    call_timeout_seconds: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScheduleManifestEntry {
    every: String,
    method: String,
    #[serde(default)]
    args: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum RuntimeKind {
    #[default]
    Bun,
    Native,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Placement {
    #[default]
    Single,
    PerMachine,
    Fleet,
}

impl Placement {
    fn word(self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::PerMachine => "per-machine",
            Self::Fleet => "fleet",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Transport {
    Ndjson,
    McpStdio,
    None,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Callback {
    Cairn,
    None,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ArtifactsManifest {
    version: String,
    prove: Vec<String>,
    targets: BTreeMap<String, ArtifactTargetManifest>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ArtifactTargetManifest {
    url: String,
    sha256: String,
    size: u64,
    #[serde(default)]
    archive: Option<cairn_common::archive::ArchiveKind>,
    executable: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProbeManifest {
    args: Vec<String>,
    every: String,
    ready: String,
    #[serde(default)]
    reason: Vec<String>,
    #[serde(default)]
    waiting_for_operator: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ServiceManifest {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    runtime: RuntimeKind,
    #[serde(default)]
    placement: Placement,
    #[serde(default)]
    callback: Option<Callback>,
    #[serde(default)]
    transport: Option<Transport>,
    #[serde(default)]
    entry: Option<String>,
    #[serde(default)]
    start: Option<StartPolicy>,
    #[serde(default)]
    executor: Option<ServiceExecutor>,
    #[serde(default)]
    env: Option<BTreeMap<String, String>>,
    #[serde(default)]
    limits: ServiceLimitsManifest,
    #[serde(default)]
    schedule: Option<Vec<ScheduleManifestEntry>>,
    #[serde(default)]
    idle_stop_after: Option<String>,
    #[serde(default)]
    args: Option<Vec<String>>,
    #[serde(default)]
    artifacts: Option<ArtifactsManifest>,
    #[serde(default)]
    probe: Option<ProbeManifest>,
}

pub const MAX_ARTIFACT_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_ARGS: usize = 32;
const MIN_PROBE_EVERY: Duration = Duration::from_secs(60);
const MAX_PROBE_EVERY: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeArtifact {
    pub url: String,
    pub sha256: String,
    pub size: u64,
    pub archive: Option<cairn_common::archive::ArchiveKind>,
    pub executable: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeSpec {
    pub args: Vec<String>,
    pub every: Duration,
    pub ready: String,
    pub reason: Vec<String>,
    pub waiting_for_operator: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeSpec {
    pub args: Vec<String>,
    pub version: String,
    pub prove: Vec<String>,
    pub targets: BTreeMap<String, NativeArtifact>,
    probe: Option<ProbeSpec>,
}

impl NativeSpec {
    pub fn resident_probe(&self) -> Option<&ProbeSpec> {
        self.probe.as_ref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Runtime {
    Bun { entry: String },
    Native(NativeSpec),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleEntry {
    pub every: String,
    pub every_ms: i64,
    pub method: String,
    pub args: serde_json::Value,
}

impl ScheduleEntry {
    pub fn key(&self) -> String {
        let mut hasher = Sha256::new();
        for part in [
            self.method.as_bytes(),
            &self.every_ms.to_be_bytes(),
            self.args.to_string().as_bytes(),
        ] {
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part);
        }
        format!("{:x}", hasher.finalize())[..16].to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceLimits {
    pub memory_mb: u32,
    pub concurrency: u32,
    pub call_timeout_seconds: u32,
}

impl Default for ServiceLimits {
    fn default() -> Self {
        Self {
            memory_mb: DEFAULT_MEMORY_MB,
            concurrency: DEFAULT_CONCURRENCY,
            call_timeout_seconds: DEFAULT_CALL_TIMEOUT_SECONDS,
        }
    }
}

impl ServiceLimits {
    pub fn queue_depth(&self) -> u32 {
        self.concurrency.saturating_mul(2)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceDeclaration {
    pub id: String,
    pub name: String,
    pub description: String,
    pub runtime: Runtime,
    pub placement: Placement,
    pub transport: Transport,
    pub callback: Callback,
    pub start: StartPolicy,
    pub executor: Option<ExecutorSelector>,
    pub env: BTreeMap<String, String>,
    pub limits: ServiceLimits,
    pub schedule: Vec<ScheduleEntry>,
    pub idle_stop_after: Option<Duration>,
    pub manifest_text: String,
}

impl ServiceDeclaration {
    pub fn entry(&self) -> Option<&str> {
        match &self.runtime {
            Runtime::Bun { entry } => Some(entry),
            Runtime::Native(_) => None,
        }
    }

    pub fn native(&self) -> Option<&NativeSpec> {
        match &self.runtime {
            Runtime::Native(native) => Some(native),
            Runtime::Bun { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServicePackage {
    pub lease_service_id: Option<String>,
    pub declaration: ServiceDeclaration,
    pub files: Vec<(String, Vec<u8>)>,
    pub source_hash: String,
    pub launch: Option<NativeLaunch>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeLaunch {
    pub program: String,
    pub args: Vec<String>,
    pub sandbox_mode: cairn_common::executor_protocol::ProcessSandboxMode,
    pub source: LaunchSource,
    pub set_by: Option<cairn_config::fleet::SetBy>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchSource {
    Artifact,
    Override,
}

impl LaunchSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Artifact => "artifact",
            Self::Override => "override",
        }
    }
}

impl NativeLaunch {
    pub fn artifact(
        program: String,
        args: Vec<String>,
        set_by: Option<cairn_config::fleet::SetBy>,
    ) -> Self {
        Self {
            program,
            args,
            sandbox_mode: cairn_common::executor_protocol::ProcessSandboxMode::Unconfined,
            source: LaunchSource::Artifact,
            set_by,
        }
    }

    pub fn overriding(
        program: String,
        args: Vec<String>,
        set_by: Option<cairn_config::fleet::SetBy>,
    ) -> Self {
        Self {
            program,
            args,
            sandbox_mode: cairn_common::executor_protocol::ProcessSandboxMode::CredentialFloor,
            source: LaunchSource::Override,
            set_by,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceListing {
    pub id: String,
    pub declaration: Result<ServiceDeclaration, String>,
}

pub trait ServiceSource: Send + Sync {
    fn revision(&self) -> &str;
    fn list(&self) -> Result<Vec<ServiceListing>, String>;
    fn package(&self, id: &str) -> Result<Option<ServicePackage>, String>;
    fn refusal(&self, _id: &str) -> Option<String> {
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageOrigin {
    package: String,
    manifest: String,
    pack_owned: bool,
}

impl PackageOrigin {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn repository(id: &str) -> Self {
        let services_dir = cairn_config::project_source::tree_rel("services");
        Self {
            package: format!("{services_dir}/{id}"),
            manifest: format!("{services_dir}/{id}/{MANIFEST_FILE}"),
            pack_owned: false,
        }
    }

    pub fn thread(uri: &str) -> Self {
        Self {
            package: uri.to_string(),
            manifest: format!("{uri} (title, description, entry, manifest)"),
            pack_owned: false,
        }
    }

    pub fn pack(pack: &str, id: &str) -> Self {
        Self {
            package: format!("pack {pack}: {PACK_SERVICES_DIR}/{id}"),
            manifest: format!("pack {pack}: {PACK_SERVICES_DIR}/{id}/{MANIFEST_FILE}"),
            pack_owned: true,
        }
    }
}

pub const PACK_SERVICES_DIR: &str = "services";

pub fn is_valid_service_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

pub fn parse_service_manifest_in(
    origin: &PackageOrigin,
    id: &str,
    text: &str,
) -> Result<ServiceDeclaration, String> {
    let (package, manifest_place) = (&origin.package, &origin.manifest);
    if !is_valid_service_id(id) {
        return Err(format!(
            "service id `{id}` must match ^[a-z][a-z0-9-]{{0,62}}$ ({package})"
        ));
    }
    let manifest: ServiceManifest =
        serde_yaml::from_str(text).map_err(|error| format!("{manifest_place}: {error}"))?;
    if manifest.name.trim().is_empty() {
        return Err(format!(
            "{manifest_place}: `name` must say what a person calls this service"
        ));
    }
    if manifest.placement != Placement::Single && !origin.pack_owned {
        return Err(format!(
            "{manifest_place}: `placement: {}` is legal only for a service a pack ships; a project or thread service runs one instance",
            manifest.placement.word()
        ));
    }
    if manifest.runtime == RuntimeKind::Native {
        return parse_native(origin, id, text, manifest);
    }
    for (key, present) in [
        ("args", manifest.args.is_some()),
        ("artifacts", manifest.artifacts.is_some()),
        ("probe", manifest.probe.is_some()),
    ] {
        if present {
            return Err(format!(
                "{manifest_place}: `{key}` applies only to `runtime: native`"
            ));
        }
    }
    if manifest.placement != Placement::Single {
        return Err(format!(
            "{manifest_place}: `placement: {}` needs `runtime: native`; a bun service runs one instance",
            manifest.placement.word()
        ));
    }
    if manifest.callback == Some(Callback::None) {
        return Err(format!(
            "{manifest_place}: `callback: none` is refused for a bun service, which reaches Cairn only through its callback"
        ));
    }
    if let Some(transport @ (Transport::McpStdio | Transport::None)) = manifest.transport {
        return Err(format!(
            "{manifest_place}: `transport: {}` is refused for a bun service, whose transport is ndjson",
            transport_word(transport)
        ));
    }
    let start = manifest.start.unwrap_or_default();

    let entry = manifest
        .entry
        .unwrap_or_else(|| DEFAULT_ENTRY.to_string())
        .trim()
        .to_string();
    validate_entry(&entry).map_err(|error| format!("{package}: {error}"))?;

    let env = manifest.env.unwrap_or_default();
    for key in env.keys() {
        validate_env_key(key).map_err(|error| format!("{package}: {error}"))?;
    }

    let executor = match manifest.executor {
        None => None,
        Some(executor) => {
            let selector = ExecutorSelector {
                name: executor.name.filter(|name| !name.trim().is_empty()),
                os: executor.os.filter(|os| !os.trim().is_empty()),
                required_toolchains: executor.required_toolchains,
                ..ExecutorSelector::default()
            };
            selector
                .validate()
                .map_err(|error| format!("{package}: executor: {error}"))?;
            Some(selector)
        }
    };

    let limits =
        resolve_limits(&manifest.limits).map_err(|error| format!("{package}: limits: {error}"))?;
    let schedule = resolve_schedule(manifest.schedule.as_deref().unwrap_or_default())
        .map_err(|error| format!("{package}: {error}"))?;
    let idle_stop_after = resolve_idle_stop(start, manifest.idle_stop_after.as_deref())
        .map_err(|error| format!("{package}: {error}"))?;

    Ok(ServiceDeclaration {
        id: id.to_string(),
        name: manifest.name.trim().to_string(),
        description: manifest.description.trim().to_string(),
        runtime: Runtime::Bun { entry },
        placement: Placement::Single,
        transport: Transport::Ndjson,
        callback: Callback::Cairn,
        start,
        executor,
        env,
        limits,
        schedule,
        idle_stop_after,
        manifest_text: text.to_string(),
    })
}

fn transport_word(transport: Transport) -> &'static str {
    match transport {
        Transport::Ndjson => "ndjson",
        Transport::McpStdio => "mcp-stdio",
        Transport::None => "none",
    }
}

fn parse_native(
    origin: &PackageOrigin,
    id: &str,
    text: &str,
    manifest: ServiceManifest,
) -> Result<ServiceDeclaration, String> {
    let place = &origin.manifest;
    for (key, present, why) in [
        (
            "entry",
            manifest.entry.is_some(),
            "it runs a pinned executable, not a bun entry",
        ),
        (
            "env",
            manifest.env.is_some(),
            "its environment is the executor's own, and nothing of Cairn's reaches it",
        ),
        (
            "schedule",
            manifest.schedule.is_some(),
            "it has no methods for the supervisor to call",
        ),
        (
            "idleStopAfter",
            manifest.idle_stop_after.is_some(),
            "it runs for as long as it is selected",
        ),
        (
            "executor",
            manifest.executor.is_some(),
            "the fleet row's machine selection places it",
        ),
        (
            "start",
            manifest.start.is_some(),
            "it starts on every machine that selects it",
        ),
    ] {
        if present {
            return Err(format!(
                "{place}: `{key}` is refused for `runtime: native`: {why}"
            ));
        }
    }
    let placement = manifest.placement;
    if placement == Placement::Single {
        return Err(format!(
            "{place}: `runtime: native` needs `placement: per-machine` (one resident on each machine that selects it) or `placement: fleet` (delivered to every machine, launched on demand)"
        ));
    }
    if manifest.callback == Some(Callback::Cairn) {
        return Err(format!(
            "{place}: `callback` must be `none` for `runtime: native`: no Cairn bearer ever reaches a native resident"
        ));
    }
    let transport = match manifest.transport {
        Some(transport @ (Transport::McpStdio | Transport::None)) => transport,
        Some(Transport::Ndjson) => {
            return Err(format!(
                "{place}: `transport: ndjson` is the bun service protocol; a native service is `mcp-stdio` or `none`"
            ));
        }
        None => {
            return Err(format!(
                "{place}: `transport` is required for `runtime: native`: `mcp-stdio` or `none`"
            ));
        }
    };
    let required = |key: &str| format!("{place}: `{key}` is required for `runtime: native`");
    let args = manifest.args.ok_or_else(|| required("args"))?;
    let artifacts = manifest.artifacts.ok_or_else(|| required("artifacts"))?;
    let probe = match (placement, manifest.probe) {
        (Placement::Fleet, Some(_)) => {
            return Err(format!(
                "{place}: `probe` is refused for `placement: fleet`: a fleet service has no resident to probe; artifacts.prove proves the install"
            ));
        }
        (Placement::Fleet, None) => None,
        (_, Some(probe)) => Some(probe),
        (_, None) => {
            return Err(format!(
                "{place}: `probe` is required for `placement: per-machine`"
            ));
        }
    };
    if args.len() > MAX_ARGS {
        return Err(format!("{place}: `args` has more than {MAX_ARGS} entries"));
    }
    validate_args(&args).map_err(|error| format!("{place}: args: {error}"))?;
    let limits =
        resolve_limits(&manifest.limits).map_err(|error| format!("{place}: limits: {error}"))?;
    let native =
        resolve_native(args, artifacts, probe).map_err(|error| format!("{place}: {error}"))?;
    Ok(ServiceDeclaration {
        id: id.to_string(),
        name: manifest.name.trim().to_string(),
        description: manifest.description.trim().to_string(),
        runtime: Runtime::Native(native),
        placement,
        transport,
        callback: Callback::None,
        start: StartPolicy::Launch,
        executor: None,
        env: BTreeMap::new(),
        limits,
        schedule: Vec::new(),
        idle_stop_after: None,
        manifest_text: text.to_string(),
    })
}

fn validate_args(args: &[String]) -> Result<(), String> {
    for arg in args {
        if arg.is_empty() || arg.chars().any(char::is_control) {
            return Err(format!(
                "{arg:?} must be a non-empty argument with no control characters"
            ));
        }
    }
    Ok(())
}

fn resolve_native(
    args: Vec<String>,
    artifacts: ArtifactsManifest,
    probe: Option<ProbeManifest>,
) -> Result<NativeSpec, String> {
    let version = artifacts.version.trim();
    if version.is_empty() || version.chars().any(char::is_whitespace) {
        return Err("artifacts.version must be one word, the version every artifact proves".into());
    }
    if artifacts.prove.is_empty() {
        return Err(
            "artifacts.prove must name the arguments that make the executable print its version"
                .into(),
        );
    }
    validate_args(&artifacts.prove).map_err(|error| format!("artifacts.prove: {error}"))?;
    if artifacts.targets.is_empty() {
        return Err("artifacts.targets must name at least one target".into());
    }
    let known: Vec<&str> = [
        cairn_common::executor_protocol::RemotePlatform::DarwinArm64,
        cairn_common::executor_protocol::RemotePlatform::LinuxX86_64,
        cairn_common::executor_protocol::RemotePlatform::LinuxArm64,
        cairn_common::executor_protocol::RemotePlatform::WindowsX86_64,
    ]
    .into_iter()
    .map(|platform| platform.target())
    .collect();
    let mut targets = BTreeMap::new();
    for (target, artifact) in artifacts.targets {
        let at = format!("artifacts.targets.{target}");
        if !known.contains(&target.as_str()) {
            return Err(format!(
                "{at}: `{target}` is not a target the artifact plane serves ({})",
                known.join(", ")
            ));
        }
        if !artifact.url.starts_with("https://") {
            return Err(format!("{at}.url must be an https URL"));
        }
        if !cairn_packs::is_canonical_sha256(&artifact.sha256) {
            return Err(format!("{at}.sha256 must be 64 lowercase hex digits"));
        }
        if artifact.size == 0 || artifact.size > MAX_ARTIFACT_BYTES {
            return Err(format!(
                "{at}.size must be between 1 and {MAX_ARTIFACT_BYTES} bytes"
            ));
        }
        validate_executable(&artifact.executable, artifact.archive.is_some())
            .map_err(|error| format!("{at}.executable: {error}"))?;
        targets.insert(
            target,
            NativeArtifact {
                url: artifact.url,
                sha256: artifact.sha256,
                size: artifact.size,
                archive: artifact.archive,
                executable: artifact.executable,
            },
        );
    }
    let probe = probe.map(resolve_probe).transpose()?;
    Ok(NativeSpec {
        args,
        version: version.to_string(),
        prove: artifacts.prove,
        targets,
        probe,
    })
}

fn resolve_probe(probe: ProbeManifest) -> Result<ProbeSpec, String> {
    if probe.args.is_empty() {
        return Err("probe.args must name the arguments of the status one-shot".into());
    }
    validate_args(&probe.args).map_err(|error| format!("probe.args: {error}"))?;
    let every = cairn_core_base::duration::parse_duration_ms(probe.every.trim())
        .ok()
        .map(Duration::from_millis)
        .filter(|every| (MIN_PROBE_EVERY..=MAX_PROBE_EVERY).contains(every))
        .ok_or_else(|| {
            format!(
                "probe.every `{}` must be a duration from 1m to 24h (like 5m)",
                probe.every.trim()
            )
        })?;
    for (key, pointer) in std::iter::once(("probe.ready", &probe.ready))
        .chain(probe.reason.iter().map(|pointer| ("probe.reason", pointer)))
    {
        if !pointer.starts_with('/') {
            return Err(format!(
                "{key} `{pointer}` must be a JSON pointer, starting with `/`"
            ));
        }
    }
    if probe
        .waiting_for_operator
        .iter()
        .any(|reason| reason.trim().is_empty())
    {
        return Err("probe.waitingForOperator entries must be non-empty reasons".into());
    }
    Ok(ProbeSpec {
        args: probe.args,
        every,
        ready: probe.ready,
        reason: probe.reason,
        waiting_for_operator: probe.waiting_for_operator,
    })
}

fn validate_executable(executable: &str, archived: bool) -> Result<(), String> {
    let plain = !executable.is_empty()
        && !executable.starts_with('/')
        && !executable.contains('\\')
        && !executable.chars().any(char::is_control)
        && executable
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..");
    if !plain {
        return Err(format!(
            "`{executable}` must be a plain relative path inside the artifact, `/`-separated"
        ));
    }
    if !archived && executable.contains('/') {
        return Err(format!(
            "`{executable}` must be a file name: an artifact with no `archive` is the executable itself"
        ));
    }
    Ok(())
}

fn resolve_schedule(entries: &[ScheduleManifestEntry]) -> Result<Vec<ScheduleEntry>, String> {
    if entries.len() > MAX_SCHEDULE_ENTRIES {
        return Err(format!(
            "schedule has {} entries; a service may schedule at most {MAX_SCHEDULE_ENTRIES}",
            entries.len()
        ));
    }
    let mut resolved: Vec<ScheduleEntry> = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let at = format!("schedule[{index}]");
        let every = entry.every.trim();
        let every_ms = cairn_core_base::duration::parse_duration_ms(every)
            .ok()
            .and_then(|ms| i64::try_from(ms).ok())
            .filter(|ms| (MIN_SCHEDULE_EVERY_MS..=MAX_SCHEDULE_EVERY_MS).contains(ms))
            .ok_or_else(|| {
                format!("{at}.every `{every}` must be a duration from 5m to 30d (like 15m, 1h, 1d)")
            })?;
        let method = entry.method.trim();
        if method.is_empty()
            || method.len() > 128
            || method
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control())
        {
            return Err(format!(
                "{at}.method must name one of the service's methods (up to 128 characters, no spaces)"
            ));
        }
        let args = entry.args.clone().unwrap_or(serde_json::Value::Null);
        if args.to_string().len() > super::protocol::MAX_PARAMS_BYTES {
            return Err(format!(
                "{at}.args are larger than a call may carry ({} bytes)",
                super::protocol::MAX_PARAMS_BYTES
            ));
        }
        let resolved_entry = ScheduleEntry {
            every: every.to_string(),
            every_ms,
            method: method.to_string(),
            args,
        };
        if let Some(first) = resolved
            .iter()
            .position(|earlier| earlier.key() == resolved_entry.key())
        {
            return Err(format!("{at} repeats schedule[{first}]"));
        }
        resolved.push(resolved_entry);
    }
    Ok(resolved)
}

fn resolve_idle_stop(
    start: StartPolicy,
    written: Option<&str>,
) -> Result<Option<Duration>, String> {
    match (start, written) {
        (StartPolicy::Launch, None) => Ok(None),
        (StartPolicy::Launch, Some(_)) => Err(
            "idleStopAfter applies only to `start: on_demand`; a `launch` service runs until it is \
             stopped"
                .to_string(),
        ),
        (StartPolicy::OnDemand, None) => Ok(Some(DEFAULT_IDLE_STOP_AFTER)),
        (StartPolicy::OnDemand, Some(written)) => {
            let written = written.trim();
            cairn_core_base::duration::parse_duration_ms(written)
                .ok()
                .map(Duration::from_millis)
                .filter(|idle| (MIN_IDLE_STOP_AFTER..=MAX_IDLE_STOP_AFTER).contains(idle))
                .map(Some)
                .ok_or_else(|| {
                    format!("idleStopAfter `{written}` must be a duration from 1m to 24h (like 5m)")
                })
        }
    }
}

fn validate_entry(entry: &str) -> Result<(), String> {
    let is_script = [".ts", ".js", ".mjs"]
        .iter()
        .any(|extension| entry.ends_with(extension));
    if !is_script {
        return Err(format!("entry `{entry}` must be a .ts, .js, or .mjs file"));
    }
    if entry.starts_with('/')
        || entry.contains('\\')
        || entry.chars().any(char::is_control)
        || entry
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(format!(
            "entry `{entry}` must be a plain relative path inside the package"
        ));
    }
    Ok(())
}

// WHY: A manifest that sets SDK routing or run variables can impersonate another run.
fn validate_env_key(key: &str) -> Result<(), String> {
    let bytes = key.as_bytes();
    let well_formed = !bytes.is_empty()
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_');
    if !well_formed {
        return Err(format!("env key `{key}` must be a shell variable name"));
    }
    if key.to_ascii_uppercase().starts_with("CAIRN_") {
        return Err(format!(
            "env key `{key}` is refused: CAIRN_* variables are set by the runner"
        ));
    }
    Ok(())
}

fn resolve_limits(limits: &ServiceLimitsManifest) -> Result<ServiceLimits, String> {
    let memory_mb = limits.memory_mb.unwrap_or(DEFAULT_MEMORY_MB);
    if !(16..=MAX_MEMORY_MB).contains(&memory_mb) {
        return Err(format!("memoryMb must be between 16 and {MAX_MEMORY_MB}"));
    }
    let concurrency = limits.concurrency.unwrap_or(DEFAULT_CONCURRENCY);
    if !(1..=MAX_CONCURRENCY).contains(&concurrency) {
        return Err(format!(
            "concurrency must be between 1 and {MAX_CONCURRENCY}"
        ));
    }
    let call_timeout_seconds = limits
        .call_timeout_seconds
        .unwrap_or(DEFAULT_CALL_TIMEOUT_SECONDS);
    if !(1..=MAX_CALL_TIMEOUT_SECONDS).contains(&call_timeout_seconds) {
        return Err(format!(
            "callTimeoutSeconds must be between 1 and {MAX_CALL_TIMEOUT_SECONDS}"
        ));
    }
    Ok(ServiceLimits {
        memory_mb,
        concurrency,
        call_timeout_seconds,
    })
}

pub fn source_hash(files: &[(String, Vec<u8>)]) -> String {
    let mut sorted: Vec<&(String, Vec<u8>)> = files.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = Sha256::new();
    for (path, bytes) in sorted {
        hasher.update((path.len() as u64).to_be_bytes());
        hasher.update(path.as_bytes());
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }
    format!("{:x}", hasher.finalize())
}

#[cfg(any(test, feature = "test-utils"))]
pub fn package_from_files(
    id: &str,
    files: Vec<(String, Vec<u8>)>,
) -> Result<ServicePackage, String> {
    package_from_files_in(&PackageOrigin::repository(id), id, files)
}

pub fn package_from_files_in(
    origin: &PackageOrigin,
    id: &str,
    mut files: Vec<(String, Vec<u8>)>,
) -> Result<ServicePackage, String> {
    let package = &origin.package;
    if files.len() > MAX_PACKAGE_FILES {
        return Err(format!(
            "{package} has {} files; a service package may have at most {MAX_PACKAGE_FILES}",
            files.len()
        ));
    }
    let total: usize = files.iter().map(|(_, bytes)| bytes.len()).sum();
    if total > MAX_PACKAGE_BYTES {
        return Err(format!(
            "{package} is {total} bytes; a service package may be at most {MAX_PACKAGE_BYTES}"
        ));
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let manifest = files
        .iter()
        .find(|(path, _)| path == MANIFEST_FILE)
        .ok_or_else(|| format!("{package} has no {MANIFEST_FILE}"))?;
    let text = std::str::from_utf8(&manifest.1)
        .map_err(|_| format!("{} is not UTF-8", origin.manifest))?;
    let declaration = parse_service_manifest_in(origin, id, text)?;
    if let Some(entry) = declaration
        .entry()
        .filter(|entry| !files.iter().any(|(path, _)| path == entry))
    {
        let mut paths: Vec<&str> = files
            .iter()
            .map(|(path, _)| path.as_str())
            .filter(|path| *path != MANIFEST_FILE)
            .collect();
        paths.sort_unstable();
        return Err(format!(
            "{package}: entry `{entry}` is not in the package ({})",
            paths.join(", ")
        ));
    }
    let source_hash = source_hash(&files);
    Ok(ServicePackage {
        lease_service_id: None,
        declaration,
        files,
        source_hash,
        launch: None,
    })
}

pub struct BaseTipSource {
    repo_path: PathBuf,
    commit: String,
    services_dir: String,
}

impl BaseTipSource {
    pub fn at_commit(repo_path: PathBuf, commit: String) -> Result<Self, String> {
        let source = Self {
            repo_path,
            commit,
            services_dir: cairn_config::project_source::tree_rel("services"),
        };
        source.store()?;
        Ok(source)
    }

    // WHY: Open the object store per read; it is not `Sync` across blocking tasks.
    fn store(&self) -> Result<ObjectStore, String> {
        ObjectStore::new(&self.repo_path, None)
            .map_err(|error| format!("open repository object store: {error}"))
    }

    fn origin(&self, id: &str) -> PackageOrigin {
        PackageOrigin {
            package: format!("{}/{id}", self.services_dir),
            manifest: format!("{}/{id}/{MANIFEST_FILE}", self.services_dir),
            pack_owned: false,
        }
    }

    fn limits() -> cairn_codec::objects::ObjectReadLimits {
        cairn_core_base::git::object_read::serve_limits()
    }
}

impl ServiceSource for BaseTipSource {
    fn revision(&self) -> &str {
        &self.commit
    }

    fn list(&self) -> Result<Vec<ServiceListing>, String> {
        let store = self.store()?;
        let limits = Self::limits();
        let services_dir = &self.services_dir;
        let entries = match store.entries_at_commit(&self.commit, services_dir, &limits) {
            Ok(entries) => entries,
            Err(ObjectReadError::PathNotFound(_)) => return Ok(Vec::new()),
            Err(error) => return Err(error.to_string()),
        };
        let mut listings = Vec::new();
        for entry in entries {
            if entry.kind != TreeEntryKind::Tree {
                continue;
            }
            let manifest_path = format!("{services_dir}/{}/{MANIFEST_FILE}", entry.name);
            let text = match store.read_path_at_commit(&self.commit, &manifest_path, &limits) {
                Ok(bytes) => bytes,
                Err(ObjectReadError::PathNotFound(_)) => continue,
                Err(error) => return Err(error.to_string()),
            };
            let declaration = match std::str::from_utf8(&text) {
                Ok(text) => parse_service_manifest_in(&self.origin(&entry.name), &entry.name, text),
                Err(_) => Err(format!("{manifest_path} is not UTF-8")),
            };
            listings.push(ServiceListing {
                id: entry.name,
                declaration,
            });
        }
        listings.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(listings)
    }

    fn package(&self, id: &str) -> Result<Option<ServicePackage>, String> {
        if !is_valid_service_id(id) {
            return Ok(None);
        }
        let prefix = format!("{}/{id}", self.services_dir);
        let store = self.store()?;
        let limits = Self::limits();
        let items = match store.walk_commit(&self.commit, &prefix, &limits) {
            Ok(items) => items,
            Err(ObjectReadError::PathNotFound(_)) => return Ok(None),
            Err(error) => return Err(error.to_string()),
        };
        let mut files = Vec::new();
        for item in items {
            if item.kind != TreeEntryKind::Blob {
                continue;
            }
            let relative = item
                .path
                .strip_prefix(&prefix)
                .map(|rest| rest.trim_start_matches('/'))
                .unwrap_or(&item.path)
                .to_string();
            let bytes = store
                .blob(&item.oid, &limits)
                .map_err(|error| error.to_string())?;
            files.push((relative, bytes));
        }
        if !files.iter().any(|(path, _)| path == MANIFEST_FILE) {
            return Ok(None);
        }
        package_from_files_in(&self.origin(id), id, files).map(Some)
    }
}

pub struct WorkspaceSource(BaseTipSource);

impl WorkspaceSource {
    pub fn at_commit(repo_path: PathBuf, commit: String) -> Result<Self, String> {
        let mut source = BaseTipSource::at_commit(repo_path, commit)?;
        source.services_dir = "services".to_string();
        Ok(Self(source))
    }
}

impl ServiceSource for WorkspaceSource {
    fn revision(&self) -> &str {
        self.0.revision()
    }
    fn list(&self) -> Result<Vec<ServiceListing>, String> {
        self.0.list()
    }
    fn package(&self, id: &str) -> Result<Option<ServicePackage>, String> {
        self.0.package(id)
    }
}

const PAYLOAD_KEYS: &[&str] = &["title", "description", "files", "entry", "manifest"];

pub fn thread_package(
    name: &str,
    uri: &str,
    data: &serde_json::Value,
) -> Result<ServicePackage, String> {
    use serde_json::{Map, Value};

    let object = data
        .as_object()
        .ok_or_else(|| "a service payload is an object".to_string())?;
    if let Some(key) = object
        .keys()
        .find(|key| !PAYLOAD_KEYS.contains(&key.as_str()))
    {
        return Err(format!(
            "`{key}` is not a service field: a service carries {}",
            PAYLOAD_KEYS.join(", ")
        ));
    }
    let files = object
        .get("files")
        .and_then(Value::as_object)
        .filter(|files| !files.is_empty())
        .ok_or_else(|| {
            "a service carries files: an object of path -> text, its entry among them".to_string()
        })?;
    let mut package_files = Vec::with_capacity(files.len() + 1);
    for (path, content) in files {
        cairn_common::paths::validate_bundle_file_path(path)?;
        if path == MANIFEST_FILE {
            return Err(format!(
                "files may not include {MANIFEST_FILE}: a thread's service is declared by its \
                 title, description, entry, and manifest, and {MANIFEST_FILE} is built from them"
            ));
        }
        let text = content
            .as_str()
            .ok_or_else(|| format!("file `{path}` must be text"))?;
        package_files.push((path.clone(), text.as_bytes().to_vec()));
    }

    let mut manifest: Map<String, Value> = match object.get("manifest") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(manifest)) => manifest.clone(),
        Some(_) => {
            return Err(
                "manifest must be an object of start, env, limits, executor, schedule, and \
                 idleStopAfter"
                    .to_string(),
            );
        }
    };
    for key in ["name", "description", "entry"] {
        if manifest.contains_key(key) {
            let top = if key == "name" { "title" } else { key };
            return Err(format!(
                "manifest.{key} is refused: set `{top}` at the top of the payload instead"
            ));
        }
    }
    let text_field = |key: &str| -> Result<Option<String>, String> {
        match object.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(text)) => Ok(Some(text.clone())),
            Some(_) => Err(format!("`{key}` must be a string")),
        }
    };
    let title = text_field("title")?
        .filter(|title| !title.trim().is_empty())
        .unwrap_or_else(|| name.to_string());
    manifest.insert("name".into(), Value::String(title));
    if let Some(description) = text_field("description")? {
        manifest.insert("description".into(), Value::String(description));
    }
    let entry = text_field("entry")?.unwrap_or_else(|| DEFAULT_ENTRY.to_string());
    manifest.insert("entry".into(), Value::String(entry));
    let manifest_text = serde_json::to_string_pretty(&Value::Object(manifest))
        .map_err(|error| format!("the manifest does not serialize: {error}"))?;
    package_files.push((MANIFEST_FILE.to_string(), manifest_text.into_bytes()));
    package_from_files_in(&PackageOrigin::thread(uri), name, package_files)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ECHO: &str = "name: Echo\ndescription: Says it back.\n";

    fn parse_service_manifest(id: &str, text: &str) -> Result<ServiceDeclaration, String> {
        parse_service_manifest_in(&PackageOrigin::repository(id), id, text)
    }

    fn files(entries: &[(&str, &str)]) -> Vec<(String, Vec<u8>)> {
        entries
            .iter()
            .map(|(path, body)| (path.to_string(), body.as_bytes().to_vec()))
            .collect()
    }

    #[test]
    fn the_in_repo_reference_services_parse() {
        for (id, manifest, main) in [
            (
                "echo",
                include_str!("../../../../../.cairn/services/echo/service.yaml"),
                include_str!("../../../../../.cairn/services/echo/main.ts"),
            ),
            (
                "judge",
                include_str!("../../../../../.cairn/services/judge/service.yaml"),
                include_str!("../../../../../.cairn/services/judge/main.ts"),
            ),
        ] {
            package_from_files(id, files(&[("service.yaml", manifest), ("main.ts", main)]))
                .unwrap_or_else(|error| panic!("{id}: {error}"));
        }
    }

    const NATIVE: &str = "name: Probe
runtime: native
placement: per-machine
callback: none
transport: mcp-stdio
args: [mcp]
artifacts:
  version: 1.2.3
  prove: [--version]
  targets:
    aarch64-apple-darwin:
      url: https://example.invalid/probe.zip
      sha256: 5748ce7e08ee1e521fb4044ffa30577acf588a02d368a2f3d2bb459264d9c141
      size: 10
      archive: zip
      executable: Probe.app/Contents/MacOS/probe
    x86_64-unknown-linux-gnu:
      url: https://example.invalid/probe
      sha256: eb5765e715747caccda94ba30266d6d8616861bc9893ca152700546db938df54
      size: 10
      executable: probe
probe:
  args: [status, --json]
  every: 5m
  ready: /daemon/ready
  reason: [/reason]
  waitingForOperator: [permission-denied]
";

    fn pack_manifest(text: &str) -> Result<ServiceDeclaration, String> {
        parse_service_manifest_in(&PackageOrigin::pack("probe", "probe"), "probe", text)
    }

    #[test]
    fn the_native_rules_refuse_with_the_key_named() {
        for (edit, _) in [
            (format!("{NATIVE}entry: main.ts\n"), "`entry`"),
            (format!("{NATIVE}env:\n  A: b\n"), "`env`"),
            (format!("{NATIVE}schedule: []\n"), "`schedule`"),
            (format!("{NATIVE}idleStopAfter: 5m\n"), "`idleStopAfter`"),
            (format!("{NATIVE}executor:\n  os: linux\n"), "`executor`"),
            (
                NATIVE.replace("callback: none", "callback: cairn"),
                "`callback`",
            ),
            (NATIVE.replace("transport: mcp-stdio\n", ""), "`transport`"),
            (
                NATIVE.replace("transport: mcp-stdio", "transport: ndjson"),
                "ndjson",
            ),
            (NATIVE.replace("placement: per-machine\n", ""), "placement"),
            (NATIVE.replace("args: [mcp]\n", ""), "`args`"),
            (
                NATIVE.replace("aarch64-apple-darwin", "riscv64-unknown-linux-gnu"),
                "riscv64",
            ),
            (
                NATIVE.replace(
                    "https://example.invalid/probe.zip",
                    "http://example.invalid/probe.zip",
                ),
                "url",
            ),
            (
                NATIVE.replace("      executable: probe\n", "      executable: bin/probe\n"),
                "executable",
            ),
            (
                NATIVE.replace("Probe.app/Contents/MacOS/probe", "../probe"),
                "executable",
            ),
            (
                NATIVE.replace("ready: /daemon/ready", "ready: daemon.ready"),
                "probe.ready",
            ),
            (NATIVE.replace("every: 5m", "every: 10s"), "probe.every"),
        ] {
            pack_manifest(&edit).unwrap_err();
        }
    }

    fn fleet() -> String {
        let probe_at = NATIVE.find("probe:\n").unwrap();
        NATIVE[..probe_at].replace("placement: per-machine", "placement: fleet")
    }

    #[test]
    fn the_probe_follows_the_placement() {
        let probed = NATIVE.replace("placement: per-machine", "placement: fleet");
        pack_manifest(&probed).unwrap_err();
        let unprobed = fleet().replace("placement: fleet", "placement: per-machine");
        pack_manifest(&unprobed).unwrap_err();
    }

    #[test]
    fn fleet_placement_is_a_packs_alone() {
        parse_service_manifest("probe", &fleet()).unwrap_err();
        pack_manifest("name: Echo\nplacement: fleet\n").unwrap_err();
    }

    #[test]
    fn the_bundled_matlab_declaration_parses() {
        let text = include_str!("../../../../packs/matlab/services/matlab-mcp-server/service.yaml");
        parse_service_manifest_in(
            &PackageOrigin::pack("matlab", "matlab-mcp-server"),
            "matlab-mcp-server",
            text,
        )
        .unwrap();
    }

    #[test]
    fn a_bun_service_keeps_its_one_transport_and_its_callback() {
        for (text, _) in [
            ("name: Echo\ntransport: mcp-stdio\n", "transport: mcp-stdio"),
            ("name: Echo\ncallback: none\n", "callback: none"),
            ("name: Echo\nargs: [x]\n", "`args`"),
        ] {
            parse_service_manifest("echo", text).unwrap_err();
        }
        let explicit =
            parse_service_manifest("echo", "name: Echo\ntransport: ndjson\ncallback: cairn\n")
                .unwrap();
        assert_eq!(explicit.transport, Transport::Ndjson);
        assert_eq!(explicit.callback, Callback::Cairn);
    }

    #[test]
    fn a_full_manifest_parses() {
        let declaration = parse_service_manifest(
            "judge",
            "name: Judge\nentry: src/main.ts\nstart: launch\nexecutor:\n  os: linux\n  requiredToolchains: [uv]\nenv:\n  JUDGE_TIMEOUT_SECONDS: \"20\"\nlimits:\n  memoryMb: 512\n  concurrency: 4\n  callTimeoutSeconds: 60\n",
        )
        .unwrap();
        assert_eq!(declaration.entry(), Some("src/main.ts"));
        assert_eq!(declaration.start, StartPolicy::Launch);
        let executor = declaration.executor.unwrap();
        assert_eq!(executor.os.as_deref(), Some("linux"));
        assert_eq!(executor.required_toolchains, vec!["uv".to_string()]);
        assert_eq!(declaration.env["JUDGE_TIMEOUT_SECONDS"], "20");
        assert_eq!(
            declaration.limits,
            ServiceLimits {
                memory_mb: 512,
                concurrency: 4,
                call_timeout_seconds: 60
            }
        );
    }

    #[test]
    fn the_runner_owns_cairn_env() {
        parse_service_manifest("echo", "name: Echo\nenv:\n  CAIRN_RUN_ID: forged\n").unwrap_err();
        assert!(parse_service_manifest("echo", "name: Echo\nenv:\n  cairn_home: x\n").is_err());
        assert!(parse_service_manifest("echo", "name: Echo\nenv:\n  NOT-A-NAME: x\n").is_err());
    }

    #[test]
    fn ids_are_lowercase_names() {
        for good in ["echo", "judge-2", "a"] {
            assert!(is_valid_service_id(good), "{good}");
        }
        for bad in [
            "",
            "Echo",
            "2echo",
            "-echo",
            "echo_1",
            "echo.x",
            &"a".repeat(64),
        ] {
            assert!(!is_valid_service_id(bad), "{bad}");
        }
        assert!(parse_service_manifest("Echo", ECHO).is_err());
    }

    #[test]
    fn the_entry_stays_inside_the_package() {
        assert!(
            parse_service_manifest("echo", "name: Echo\nentry: \"a\\bc.ts\"\n").is_err(),
            "a control character in the entry is refused"
        );
        for bad in [
            "../main.ts",
            "/main.ts",
            "src/../../x.ts",
            "./main.ts",
            "main.py",
            "a\\b.ts",
        ] {
            let manifest = format!("name: Echo\nentry: '{bad}'\n");
            assert!(parse_service_manifest("echo", &manifest).is_err(), "{bad}");
        }
    }

    #[test]
    fn limits_are_bounded() {
        let parse_timeout = |seconds| {
            parse_service_manifest(
                "echo",
                &format!("name: Echo\nlimits:\n  callTimeoutSeconds: {seconds}\n"),
            )
        };
        let default = parse_service_manifest("echo", "name: Echo\n").unwrap();
        assert_eq!(default.limits.call_timeout_seconds, 30);
        assert_eq!(
            parse_timeout(3600).unwrap().limits.call_timeout_seconds,
            3600
        );
        assert!(parse_timeout(0).is_err());
        assert!(parse_timeout(3601).is_err());
        assert!(parse_service_manifest("echo", "name: Echo\nlimits:\n  concurrency: 0\n").is_err());
    }

    #[test]
    fn a_schedule_parses_within_the_interval_grammar() {
        let declaration = parse_service_manifest(
            "board",
            "name: Board\nschedule:\n  - every: 15m\n    method: refresh\n  - every: 1d\n    method: prune\n    args: {keep: 30}\n",
        )
        .unwrap();
        assert_eq!(declaration.schedule.len(), 2);
        assert_eq!(declaration.schedule[1].args["keep"], 30);
        assert_ne!(declaration.schedule[0].key(), declaration.schedule[1].key());

        for (bad, _) in [
            (
                "schedule:\n  - every: 1m\n    method: tick\n",
                "from 5m to 30d",
            ),
            (
                "schedule:\n  - every: 31d\n    method: tick\n",
                "from 5m to 30d",
            ),
            (
                "schedule:\n  - every: soon\n    method: tick\n",
                "from 5m to 30d",
            ),
            ("schedule:\n  - every: 5m\n    method: ''\n", "method"),
            (
                "schedule:\n  - every: 5m\n    method: tick\n  - every: 5m\n    method: tick\n",
                "repeats schedule[0]",
            ),
        ] {
            parse_service_manifest("board", &format!("name: Board\n{bad}")).unwrap_err();
        }
    }

    #[test]
    fn the_idle_stop_is_on_demand_only_and_bounded() {
        let declaration =
            parse_service_manifest("board", "name: Board\nidleStopAfter: 10m\n").unwrap();
        assert_eq!(declaration.idle_stop_after, Some(Duration::from_secs(600)));
        assert!(
            parse_service_manifest("board", "name: Board\nstart: launch\nidleStopAfter: 5m\n")
                .unwrap_err()
                .contains("on_demand")
        );
        for bad in ["30s", "2d", "five"] {
            assert!(
                parse_service_manifest("board", &format!("name: Board\nidleStopAfter: {bad}\n"))
                    .is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn a_package_needs_its_entry() {
        package_from_files("echo", files(&[("service.yaml", ECHO)])).unwrap_err();
    }

    #[test]
    fn the_source_hash_is_order_free_and_byte_exact() {
        let a = files(&[("service.yaml", ECHO), ("main.ts", "serve({})")]);
        let mut reordered = a.clone();
        reordered.reverse();
        assert_eq!(source_hash(&a), source_hash(&reordered));

        let framed_a = files(&[("ab", "c")]);
        let framed_b = files(&[("a", "bc")]);
        assert_ne!(source_hash(&framed_a), source_hash(&framed_b));
    }

    fn git(repo: &std::path::Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(repo)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    fn write(repo: &std::path::Path, path: &str, body: &str) {
        let path = repo.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }

    #[test]
    fn the_base_tip_source_reads_committed_packages_only() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        git(repo, &["init", "-b", "main"]);
        write(repo, ".cairn/services/echo/service.yaml", ECHO);
        write(repo, ".cairn/services/echo/main.ts", "serve({})");
        write(
            repo,
            ".cairn/services/broken/service.yaml",
            "name: Broken\nport: 1\n",
        );
        write(repo, ".cairn/services/broken/main.ts", "");
        write(repo, ".cairn/services/notes/README.md", "not a service");
        git(repo, &["add", "."]);
        git(repo, &["commit", "-m", "services"]);
        let first = git(repo, &["rev-parse", "HEAD"]);

        write(
            repo,
            ".cairn/services/echo/main.ts",
            "serve({ dirty: true })",
        );

        let source = BaseTipSource::at_commit(repo.to_path_buf(), first.clone()).unwrap();
        assert_eq!(source.revision(), first);
        let listed = source.list().unwrap();
        let ids: Vec<&str> = listed.iter().map(|l| l.id.as_str()).collect();
        assert_eq!(ids, vec!["broken", "echo"]);
        assert!(listed[0].declaration.is_err());
        assert!(listed[1].declaration.is_ok());

        let package = source.package("echo").unwrap().unwrap();
        assert_eq!(
            package.files,
            files(&[("main.ts", "serve({})"), ("service.yaml", ECHO)])
        );
        assert!(source.package("notes").unwrap().is_none());
        assert!(source.package("absent").unwrap().is_none());

        git(repo, &["add", "."]);
        git(repo, &["commit", "-m", "change echo"]);
        let second = git(repo, &["rev-parse", "HEAD"]);
        let advanced = BaseTipSource::at_commit(repo.to_path_buf(), second).unwrap();
        assert_ne!(
            advanced.package("echo").unwrap().unwrap().source_hash,
            package.source_hash
        );
    }

    #[test]
    fn workspace_packages_are_pinned_and_ignore_nested_tree_services() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        git(repo, &["init", "-b", "main"]);
        write(repo, "services/echo/service.yaml", ECHO);
        write(repo, "services/echo/main.ts", "store-v1");
        write(repo, ".cairn/services/planted/service.yaml", ECHO);
        write(repo, ".cairn/services/planted/main.ts", "planted");
        git(repo, &["add", "."]);
        git(repo, &["commit", "-m", "initial"]);
        let first = git(repo, &["rev-parse", "HEAD"]);
        let source = WorkspaceSource::at_commit(repo.to_path_buf(), first.clone()).unwrap();
        assert_eq!(source.revision(), first);
        assert_eq!(
            source
                .list()
                .unwrap()
                .iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>(),
            vec!["echo"]
        );
        assert!(source.package("planted").unwrap().is_none());
        let package = source.package("echo").unwrap().unwrap();
        assert_eq!(
            package.files,
            files(&[("main.ts", "store-v1"), ("service.yaml", ECHO)])
        );
        write(repo, "services/echo/main.ts", "store-v2");
        assert_eq!(source.package("echo").unwrap().unwrap(), package);
        git(repo, &["add", "."]);
        git(repo, &["commit", "-m", "edit"]);
        let next =
            WorkspaceSource::at_commit(repo.to_path_buf(), git(repo, &["rev-parse", "HEAD"]))
                .unwrap();
        assert_ne!(
            next.package("echo").unwrap().unwrap().source_hash,
            package.source_hash
        );
        assert_eq!(source.package("echo").unwrap().unwrap(), package);
    }

    #[test]
    fn a_repository_without_services_lists_none() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        git(repo, &["init", "-b", "main"]);
        git(repo, &["commit", "--allow-empty", "-m", "initial"]);
        let head = git(repo, &["rev-parse", "HEAD"]);
        let source = BaseTipSource::at_commit(repo.to_path_buf(), head).unwrap();
        assert!(source.list().unwrap().is_empty());
    }
}
