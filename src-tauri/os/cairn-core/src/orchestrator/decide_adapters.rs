use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_common::adapter_bundle::{
    self, BundleFile, GrantHeader, GrantUrl, ADAPTER_CONFIG, INSTINCT_MANIFEST, MAX_JSON_BYTES,
};
use cairn_common::buckets::{BucketPath, Sensitivity};
use cairn_common::executor_protocol::{AdapterStageOutcome, EdgeId, StageFile};
use cairn_models::interface::decide::DecisionRoute;
use serde::{Deserialize, Serialize};

use super::inference_route::AdapterHost;
use super::Orchestrator;
use crate::callback::types::McpCallbackRequest;
use crate::models::decision::DecisionFailure;
use crate::models::decision::DecisionQuestion;
use cairn_buckets::{BucketActor, BucketError, GrantHolder, TicketTarget, Transfer};
use cairn_common::identity::PrincipalRef;
use cairn_fleet::containment::{self, EdgeWitness};
use cairn_fleet::model_room::{AdapterStageRequest, AdapterStageTarget};

pub(crate) const ADAPTER_GRANT_TTL: Duration = Duration::from_secs(120);
const MAX_STAGE: Duration = Duration::from_secs(120);
const RELOAD_TIMEOUT: Duration = Duration::from_secs(30);
const STAGED_CAP: usize = 4096;
const PAGE: u32 = 1000;

#[derive(Clone)]
pub struct DecideCaller {
    pub request: McpCallbackRequest,
    pub project_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdapterBinding {
    pub path: String,
    pub sha256: String,
    pub object_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AdapterStaging {
    Cold,
    Warm,
    Restaged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdapterUse {
    pub uri: String,
    pub content_key: String,
    pub bundle_sha256: String,
    pub bindings: Vec<AdapterBinding>,
    pub use_id: String,
    pub staged: AdapterStaging,
    pub questions: Vec<String>,
    pub containment: Vec<EdgeWitness>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<GrantHolder>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct PinnedFile {
    pub relpath: String,
    pub path: String,
    pub sha256: String,
    pub size: u64,
    pub object_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ResolvedAdapter {
    pub uri: String,
    pub bucket_id: String,
    pub prefix: Vec<String>,
    pub content_key: String,
    pub digest: String,
    pub files: Vec<PinnedFile>,
    pub declared_bases: Vec<String>,
    pub total_bytes: u64,
    pub questions: Vec<String>,
}

#[doc(hidden)]
pub struct BucketAdapters {
    pub actor: BucketActor,
    pub resolved: Vec<ResolvedAdapter>,
    pub handle: tokio::runtime::Handle,
}

impl std::fmt::Debug for BucketAdapters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BucketAdapters")
            .field("resolved", &self.resolved)
            .finish_non_exhaustive()
    }
}

impl BucketAdapters {
    pub(crate) fn keys(&self) -> HashSet<String> {
        self.resolved
            .iter()
            .map(|adapter| adapter.content_key.clone())
            .collect()
    }
}

#[derive(Default)]
#[doc(hidden)]
pub struct StagedAdapters {
    staged: Mutex<HashSet<(String, String)>>,
    gates: Mutex<HashMap<StagedKey, StageGate>>,
}

type StagedKey = (String, String);
type StageGate = Arc<tokio::sync::Mutex<()>>;

impl StagedAdapters {
    fn contains(&self, key: &(String, String)) -> bool {
        self.staged.lock().unwrap().contains(key)
    }

    fn insert(&self, key: (String, String)) {
        let mut staged = self.staged.lock().unwrap();
        if staged.len() >= STAGED_CAP {
            staged.clear();
            self.gates.lock().unwrap().clear();
        }
        staged.insert(key);
    }

    pub(crate) fn invalidate(&self, endpoint: &str, content_key: &str) {
        self.staged
            .lock()
            .unwrap()
            .remove(&(endpoint.to_string(), content_key.to_string()));
    }

    #[doc(hidden)]
    pub fn gate(&self, key: &StagedKey) -> StageGate {
        self.gates
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone()
    }
}

pub(crate) fn is_bucket_uri(adapter: &str) -> bool {
    adapter.trim_start().starts_with("cairn://")
}

fn effective<'a>(adapter: Option<&'a str>, question: &'a DecisionQuestion) -> Option<&'a str> {
    question.adapter.as_deref().or(adapter)
}

#[doc(hidden)]
pub fn names_bucket_uri(adapter: Option<&str>, questions: &[DecisionQuestion]) -> bool {
    adapter.is_some_and(is_bucket_uri)
        || questions
            .iter()
            .filter_map(|question| question.adapter.as_deref())
            .any(is_bucket_uri)
}

struct BucketUri {
    project: String,
    home: cairn_uri::ThreadHome,
    bucket: String,
    prefix: Vec<String>,
}

fn parse_bucket_uri(uri: &str) -> Result<BucketUri, String> {
    let not_bucket = || {
        format!(
            "`{uri}` is not a thread bucket prefix: name cairn://p/<project>/t/<thread>/buckets/<bucket>/<prefix>"
        )
    };
    let resource = cairn_uri::parse_uri(uri.trim()).ok_or_else(not_bucket)?;
    let resource = cairn_uri::delegate_thread_descendant(resource)?;
    let cairn_uri::CairnResource::ThreadBucket {
        project,
        home,
        bucket,
        path,
    } = resource
    else {
        return Err(not_bucket());
    };
    if path.is_empty() {
        return Err(format!(
            "`{uri}` names a whole bucket; name the prefix that holds the adapter bundle"
        ));
    }
    Ok(BucketUri {
        project,
        home,
        bucket,
        prefix: path,
    })
}

fn adapter_problem(adapter: &str) -> Option<String> {
    if is_bucket_uri(adapter) {
        return parse_bucket_uri(adapter).err();
    }
    adapter_bundle::is_reserved_name(adapter).then(|| {
        format!(
            "`{}`: `bucket-…` names are reserved for adapters staged from a bucket URI; name the bucket URI instead",
            adapter.trim()
        )
    })
}

#[doc(hidden)]
pub fn adapter_problems(adapter: Option<&str>, questions: &[DecisionQuestion]) -> Vec<String> {
    let mut problems: Vec<String> = adapter
        .and_then(adapter_problem)
        .map(|problem| format!("adapter {problem}"))
        .into_iter()
        .collect();
    for question in questions {
        if let Some(problem) = question.adapter.as_deref().and_then(adapter_problem) {
            problems.push(format!("question '{}' adapter {problem}", question.name));
        }
    }
    problems
}

fn failure(uri: &str, error: BucketError) -> DecisionFailure {
    match error {
        BucketError::Unavailable(_) | BucketError::Retry(_) => {
            DecisionFailure::Failed(format!("{uri}: {error}"))
        }
        other => DecisionFailure::Unanswerable(format!("{uri}: {other}")),
    }
}

fn declared_bases(config: &[u8], manifest: Option<&[u8]>) -> Vec<String> {
    let strings = |bytes: &[u8], keys: &[&str]| -> Vec<String> {
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes) else {
            return Vec::new();
        };
        keys.iter()
            .filter_map(|key| value.get(*key)?.as_str())
            .map(str::trim)
            .filter(|base| !base.is_empty())
            .map(str::to_string)
            .collect()
    };
    let mut bases = strings(config, &["base_model_name_or_path", "model"]);
    if let Some(manifest) = manifest {
        bases.extend(strings(
            manifest,
            &["base_model", "backbone", "backbone_model", "backbone_path"],
        ));
    }
    bases.dedup();
    bases
}

async fn resolve_one(
    orch: &Orchestrator,
    actor: &BucketActor,
    uri: &str,
    parsed: &BucketUri,
) -> Result<ResolvedAdapter, DecisionFailure> {
    let service = orch
        .buckets()
        .map_err(|error| DecisionFailure::Failed(format!("{uri}: {error}")))?;
    let bucket_id = service
        .resolve(&parsed.project, &parsed.home, &parsed.bucket)
        .await
        .map_err(|error| failure(uri, error))?;
    let prefix = format!("{}/", parsed.prefix.join("/"));
    for _ in 0..2 {
        let mut entries = Vec::new();
        let mut after: Option<String> = None;
        let sensitivity = loop {
            let page = service
                .list(actor, &bucket_id, &parsed.prefix, after.as_deref(), PAGE)
                .await
                .map_err(|error| failure(uri, error))?;
            entries.extend(page.entries);
            match page.next_after {
                Some(next) => after = Some(next),
                None => break page.sensitivity,
            }
        };
        if sensitivity == Sensitivity::Restricted {
            return Err(DecisionFailure::Unanswerable(format!(
                "{uri} is in a restricted bucket; restricted buckets are never staged into a shared inference adapter cache"
            )));
        }
        let mut files = Vec::with_capacity(entries.len());
        for entry in &entries {
            files.push(PinnedFile {
                relpath: entry
                    .path
                    .strip_prefix(&prefix)
                    .unwrap_or(&entry.path)
                    .to_string(),
                path: entry.path.clone(),
                sha256: entry.sha256.clone(),
                size: u64::try_from(entry.size_bytes).unwrap_or(u64::MAX),
                object_id: entry.object_id.clone(),
            });
        }
        let bundle = adapter_bundle::validate(
            &files
                .iter()
                .map(|file| BundleFile {
                    relpath: file.relpath.clone(),
                    sha256: file.sha256.clone(),
                    size: file.size,
                })
                .collect::<Vec<_>>(),
        )
        .map_err(|error| DecisionFailure::Unanswerable(format!("{uri}: {error}")))?;
        let mut pinned = true;
        let mut read = BTreeMap::new();
        for name in [ADAPTER_CONFIG, INSTINCT_MANIFEST] {
            let Some(file) = files.iter().find(|file| file.relpath == name) else {
                continue;
            };
            let path = BucketPath::parse(&file.path)
                .map_err(|error| DecisionFailure::Unanswerable(format!("{uri}: {error}")))?;
            let (entry, bytes) = service
                .read_bytes(actor, &bucket_id, &path, MAX_JSON_BYTES)
                .await
                .map_err(|error| failure(uri, error))?;
            if entry.sha256 != file.sha256 || entry.object_id != file.object_id {
                pinned = false;
                break;
            }
            read.insert(name, bytes);
        }
        if !pinned {
            continue;
        }
        files.sort_by(|a, b| a.relpath.cmp(&b.relpath));
        return Ok(ResolvedAdapter {
            uri: uri.trim().to_string(),
            bucket_id: bucket_id.clone(),
            prefix: parsed.prefix.clone(),
            content_key: bundle.content_key,
            digest: bundle.digest,
            declared_bases: declared_bases(
                read.get(ADAPTER_CONFIG)
                    .map(Vec::as_slice)
                    .unwrap_or_default(),
                read.get(INSTINCT_MANIFEST).map(Vec::as_slice),
            ),
            total_bytes: bundle.total_bytes,
            files,
            questions: Vec::new(),
        });
    }
    Err(DecisionFailure::Unanswerable(format!(
        "{uri}: the prefix changed while staging; retry"
    )))
}

#[doc(hidden)]
pub async fn resolve(
    orch: &Orchestrator,
    caller: Option<&DecideCaller>,
    adapter: &mut Option<String>,
    questions: &mut [DecisionQuestion],
) -> Result<Option<BucketAdapters>, DecisionFailure> {
    if !names_bucket_uri(adapter.as_deref(), questions) {
        return Ok(None);
    }
    let Some(caller) = caller else {
        return Err(DecisionFailure::Unanswerable(
            "bucket adapters need a calling run".into(),
        ));
    };
    let mut uses: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for question in questions.iter() {
        if let Some(uri) = effective(adapter.as_deref(), question).filter(|a| is_bucket_uri(a)) {
            uses.entry(uri.trim().to_string())
                .or_default()
                .push(question.name.clone());
        }
    }
    if let Some(uri) = adapter.as_deref().filter(|a| is_bucket_uri(a)) {
        uses.entry(uri.trim().to_string()).or_default();
    }
    let mut parsed = Vec::with_capacity(uses.len());
    for uri in uses.keys() {
        let bucket = parse_bucket_uri(uri).map_err(DecisionFailure::Unanswerable)?;
        let own = caller.project_key.as_deref().unwrap_or_default();
        if !bucket.project.eq_ignore_ascii_case(own) {
            return Err(DecisionFailure::Unanswerable(format!(
                "`{uri}` is in project {}; a decision stages bucket adapters only from its own project{}",
                bucket.project,
                if own.is_empty() {
                    String::new()
                } else {
                    format!(" ({own})")
                }
            )));
        }
        parsed.push((uri.clone(), bucket));
    }
    let actor = BucketActor::from_request(orch, &caller.request)
        .await
        .map_err(|error| DecisionFailure::Unanswerable(format!("bucket adapters: {error}")))?;
    let mut resolved = Vec::with_capacity(parsed.len());
    for (uri, bucket) in &parsed {
        let mut adapter = resolve_one(orch, &actor, uri, bucket).await?;
        adapter.questions = uses.get(uri).cloned().unwrap_or_default();
        resolved.push(adapter);
    }
    let key_of = |name: &str| {
        resolved
            .iter()
            .find(|adapter| adapter.uri == name.trim())
            .map(|adapter| adapter.content_key.clone())
    };
    if let Some(key) = adapter.as_deref().and_then(key_of) {
        *adapter = Some(key);
    }
    for question in questions.iter_mut() {
        if let Some(key) = question.adapter.as_deref().and_then(key_of) {
            question.adapter = Some(key);
        }
    }
    Ok(Some(BucketAdapters {
        actor,
        resolved,
        handle: tokio::runtime::Handle::current(),
    }))
}

fn last_segment(name: &str) -> String {
    let trimmed = name.trim().trim_end_matches('/');
    Path::new(trimmed)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(trimmed)
        .to_ascii_lowercase()
}

#[doc(hidden)]
pub fn admit(host: &AdapterHost, resolved: &[ResolvedAdapter]) -> Result<(), String> {
    let keyed_engine = host.native && host.engine == Some(cairn_inference::profile::Server::Omlx);
    if !keyed_engine || !host.keyed {
        return Err(
            "this deployment's engine has no API key, so anything that can reach it could use a staged adapter"
                .into(),
        );
    }
    let served: Vec<String> = host
        .model_names
        .iter()
        .map(|name| last_segment(name))
        .collect();
    for adapter in resolved {
        if let Some(base) = adapter
            .declared_bases
            .iter()
            .find(|base| !served.contains(&last_segment(base)))
        {
            return Err(format!(
                "adapter {} was trained on `{}`; deployment {} serves {}",
                adapter.uri,
                last_segment(base),
                host.deployment,
                host.model_names
                    .iter()
                    .map(|name| format!("`{name}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    Ok(())
}

#[doc(hidden)]
pub fn inference_containment(
    os: &str,
    refused: impl Fn(EdgeId) -> Result<EdgeWitness, String>,
) -> Result<Vec<EdgeWitness>, String> {
    let edges: &[EdgeId] = match os {
        "macos" => &[EdgeId::ExecutorInferenceRead],
        "linux" => &[EdgeId::ExecutorInferenceRead, EdgeId::KernelTlsAttach],
        other => return Err(format!("{other} has no inference directory mask")),
    };
    let mut problems = Vec::new();
    let mut witnesses = Vec::new();
    for edge in edges {
        match refused(*edge) {
            Ok(witness) => witnesses.push(witness),
            Err(problem) => problems.push(problem),
        }
    }
    if problems.is_empty() {
        Ok(witnesses)
    } else {
        Err(problems.join("; "))
    }
}

pub(crate) fn holder_of(target: &AdapterStageTarget) -> Option<GrantHolder> {
    match target {
        AdapterStageTarget::Head { .. } => None,
        AdapterStageTarget::Dedicated(target) => Some(GrantHolder {
            principal: PrincipalRef::Machine {
                device_id: target.session.device_id.clone(),
            },
            executor_id: target.session.executor_id.clone(),
            generation: target.session.generation,
        }),
    }
}

#[doc(hidden)]
pub struct Staging {
    pub uses: Vec<AdapterUse>,
    pub containment: Vec<EdgeWitness>,
    pub target: AdapterStageTarget,
}

impl Orchestrator {
    #[doc(hidden)]
    pub fn stage_bucket_adapters(
        &self,
        adapters: &BucketAdapters,
        host: &AdapterHost,
        endpoint: &str,
        stager: &dyn AdapterStager,
        deadline: Option<Instant>,
    ) -> Result<Staging, DecisionFailure> {
        admit(host, &adapters.resolved).map_err(DecisionFailure::Unanswerable)?;
        let target = self
            .fleet
            .adapter_stage_target(&host.executor)
            .map_err(|why| {
                DecisionFailure::Unanswerable(format!(
                    "{} cannot take bucket adapters: {why}",
                    host.executor
                ))
            })?;
        let containment = stager
            .containment(&target)
            .map_err(DecisionFailure::Unanswerable)?;
        let call = AdapterCall {
            orch: self,
            adapters,
            host,
            endpoint,
            stager,
            deadline,
            containment: &containment,
            target: &target,
        };
        let ensured = call.ensure(&HashSet::new())?;
        let uses = call.journal(&ensured)?;
        Ok(Staging {
            uses,
            containment,
            target,
        })
    }

    pub(crate) fn adapter_containment(
        &self,
        target: &AdapterStageTarget,
        handle: &tokio::runtime::Handle,
    ) -> Result<Vec<EdgeWitness>, String> {
        let (name, verdict) = match target {
            AdapterStageTarget::Head { executor, .. } => {
                (executor.as_str(), self.head_containment(executor))
            }
            AdapterStageTarget::Dedicated(dedicated) => (
                dedicated.host.as_str(),
                handle.block_on(containment::paired_host_containment(
                    &self.fleet,
                    &self.db.local,
                    dedicated,
                )),
            ),
        };
        verdict.map_err(|evidence| {
            format!(
                "{name} cannot keep cells out of its inference directory ({evidence}), so bucket adapters are not staged there"
            )
        })
    }

    fn head_containment(&self, head: &str) -> Result<Vec<EdgeWitness>, String> {
        let machine = self
            .fleet
            .attached_machines(cairn_fleet::unix_time_ms())
            .into_iter()
            .find(|machine| machine.name.eq_ignore_ascii_case(head));
        match &machine {
            None => Err("it is not attached".to_string()),
            Some(machine) => {
                inference_containment(&machine.advertisement.capabilities.os, |edge| {
                    containment::edge_refused(machine, edge)
                })
            }
        }
    }
}

#[doc(hidden)]
pub trait AdapterStager {
    fn containment(&self, target: &AdapterStageTarget) -> Result<Vec<EdgeWitness>, String>;
    fn stage(
        &self,
        target: &AdapterStageTarget,
        request: AdapterStageRequest,
        within: Duration,
    ) -> Result<AdapterStageOutcome, String>;
    fn reload(&self, content_key: &str, within: Duration) -> Result<Vec<String>, String>;
}

pub(crate) struct FleetStager<'a> {
    pub orch: &'a Orchestrator,
    pub route: &'a DecisionRoute,
    pub handle: &'a tokio::runtime::Handle,
}

impl AdapterStager for FleetStager<'_> {
    fn containment(&self, target: &AdapterStageTarget) -> Result<Vec<EdgeWitness>, String> {
        self.orch.adapter_containment(target, self.handle)
    }

    fn stage(
        &self,
        target: &AdapterStageTarget,
        request: AdapterStageRequest,
        within: Duration,
    ) -> Result<AdapterStageOutcome, String> {
        let wait = match target {
            AdapterStageTarget::Head { executor, .. } => {
                self.orch.fleet.stage_adapter(executor, request)?
            }
            AdapterStageTarget::Dedicated(dedicated) => self
                .orch
                .fleet
                .stage_dedicated_adapter(dedicated, request)?,
        };
        self.handle.block_on(wait.outcome(within))
    }

    fn reload(&self, content_key: &str, within: Duration) -> Result<Vec<String>, String> {
        cairn_models::decide::reload_adapters(self.route, Some(content_key), within)
            .map(|reload| {
                reload
                    .discovered
                    .into_iter()
                    .map(|adapter| adapter.name)
                    .collect()
            })
            .map_err(|error| error.to_string())
    }
}

#[doc(hidden)]
pub enum Granted {
    Files(Vec<StageFile>),
    Changed,
}

fn before(deadline: Option<Instant>) -> Result<(), DecisionFailure> {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(DecisionFailure::Failed(
            "the decision's deadline passed while its adapter grants were minted".into(),
        ));
    }
    Ok(())
}

#[doc(hidden)]
pub async fn grants(
    orch: &Orchestrator,
    actor: &BucketActor,
    adapter: &ResolvedAdapter,
    colocated: bool,
    holder: Option<GrantHolder>,
    deadline: Option<Instant>,
) -> Result<Granted, DecisionFailure> {
    let uri = &adapter.uri;
    let service = orch
        .buckets()
        .map_err(|error| DecisionFailure::Failed(format!("{uri}: {error}")))?
        .with_holder(holder);
    let mut files = Vec::with_capacity(adapter.files.len());
    for file in &adapter.files {
        let path = BucketPath::parse(&file.path)
            .map_err(|error| DecisionFailure::Unanswerable(format!("{uri}: {error}")))?;
        before(deadline)?;
        let grant = service
            .begin_download_within(actor, &adapter.bucket_id, &path, ADAPTER_GRANT_TTL)
            .await
            .map_err(|error| failure(uri, error))?;
        if grant.entry.sha256 != file.sha256 || grant.entry.object_id != file.object_id {
            return Ok(Granted::Changed);
        }
        let target = TicketTarget::Download {
            bucket_id: adapter.bucket_id.clone(),
            path,
        };
        let (url, authorization) = match grant.transfer {
            transfer @ Transfer::Presigned { .. } => {
                before(deadline)?;
                let ticket = service
                    .transfer_ticket(actor, &grant.download_id, target, transfer, uri)
                    .await
                    .map_err(|error| failure(uri, error))?;
                let url = service
                    .redeem_presigned_ticket(&ticket.token, &grant.download_id, "GET", actor)
                    .map_err(|error| failure(uri, error))?;
                (GrantUrl::new(url.to_string()), None)
            }
            transfer @ Transfer::Local if colocated => {
                before(deadline)?;
                let ticket = service
                    .transfer_ticket(actor, &grant.download_id, target, transfer, uri)
                    .await
                    .map_err(|error| failure(uri, error))?;
                let url = ticket.url.ok_or_else(|| {
                    DecisionFailure::Failed(format!("{uri}: the local ticket names no route"))
                })?;
                (
                    GrantUrl::new(url),
                    Some(GrantHeader::new(
                        "authorization",
                        format!("Bearer {}", ticket.token),
                    )),
                )
            }
            Transfer::Multipart { .. } => {
                return Err(DecisionFailure::Failed(
                    "a bucket download unexpectedly returned multipart upload geometry".into(),
                ))
            }
            Transfer::Local | Transfer::AlreadyPresent => {
                return Err(DecisionFailure::Unanswerable(
                    "this install's bucket store cannot presign, so a remote inference host cannot fetch the bundle; remote staging on local-only installs waits on cairn/9730"
                        .into(),
                ))
            }
        };
        files.push(StageFile {
            relpath: file.relpath.clone(),
            sha256: file.sha256.clone(),
            size: file.size,
            url,
            authorization,
        });
    }
    Ok(Granted::Files(files))
}

#[doc(hidden)]
pub struct AdapterCall<'a> {
    pub orch: &'a Orchestrator,
    pub adapters: &'a BucketAdapters,
    pub host: &'a AdapterHost,
    pub endpoint: &'a str,
    pub stager: &'a dyn AdapterStager,
    pub deadline: Option<Instant>,
    pub containment: &'a [EdgeWitness],
    pub target: &'a AdapterStageTarget,
}

#[doc(hidden)]
pub struct Ensured {
    pub staged: AdapterStaging,
    pub containment: Vec<EdgeWitness>,
}

impl AdapterCall<'_> {
    #[doc(hidden)]
    pub fn journal(&self, ensured: &[Ensured]) -> Result<Vec<AdapterUse>, DecisionFailure> {
        let holder = holder_of(self.target);
        let service = self
            .orch
            .buckets()
            .map_err(|error| DecisionFailure::Failed(format!("bucket adapters: {error}")))?
            .with_holder(holder.clone());
        let mut uses = Vec::with_capacity(self.adapters.resolved.len());
        for (adapter, ensured) in self.adapters.resolved.iter().zip(ensured) {
            let evidence = ensured
                .containment
                .iter()
                .map(EdgeWitness::describe)
                .collect::<Vec<_>>()
                .join("; ");
            let use_id = self
                .adapters
                .handle
                .block_on(service.record_use(
                    &self.adapters.actor,
                    &adapter.bucket_id,
                    &adapter.prefix,
                    &adapter.digest,
                    adapter.total_bytes,
                    &adapter.content_key,
                    Some(evidence.as_str()).filter(|text| !text.is_empty()),
                ))
                .map_err(|error| failure(&adapter.uri, error))?;
            uses.push(AdapterUse {
                uri: adapter.uri.clone(),
                content_key: adapter.content_key.clone(),
                bundle_sha256: adapter.digest.clone(),
                bindings: adapter
                    .files
                    .iter()
                    .map(|file| AdapterBinding {
                        path: file.path.clone(),
                        sha256: file.sha256.clone(),
                        object_id: file.object_id.clone(),
                    })
                    .collect(),
                use_id,
                staged: ensured.staged,
                questions: adapter.questions.clone(),
                containment: ensured.containment.clone(),
                holder: holder.clone(),
            });
        }
        Ok(uses)
    }

    fn within(&self) -> Result<Duration, DecisionFailure> {
        let within = self
            .deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
            .unwrap_or(MAX_STAGE)
            .min(MAX_STAGE);
        if within.is_zero() {
            return Err(DecisionFailure::Failed(
                "the decision's deadline passed before its bucket adapters were staged".into(),
            ));
        }
        Ok(within)
    }

    pub(crate) fn restage(
        &self,
        uses: &mut [AdapterUse],
        force: &HashSet<String>,
    ) -> Result<(), DecisionFailure> {
        for (used, ensured) in uses.iter_mut().zip(self.ensure(force)?) {
            if ensured.staged != AdapterStaging::Warm {
                used.staged = ensured.staged;
                used.containment = ensured.containment;
            }
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn ensure(&self, force: &HashSet<String>) -> Result<Vec<Ensured>, DecisionFailure> {
        let staged = &self.orch.decision_staged_adapters;
        let mut ensured = Vec::with_capacity(self.adapters.resolved.len());
        let warm = || Ensured {
            staged: AdapterStaging::Warm,
            containment: self.containment.to_vec(),
        };
        for adapter in &self.adapters.resolved {
            let restage = force.contains(&adapter.content_key);
            let key = (self.endpoint.to_string(), adapter.content_key.clone());
            if restage {
                staged.invalidate(self.endpoint, &adapter.content_key);
            } else if staged.contains(&key) {
                ensured.push(warm());
                continue;
            }
            let gate = staged.gate(&key);
            let waited = self.within()?;
            let _held = self
                .adapters
                .handle
                .block_on(async { tokio::time::timeout(waited, gate.lock()).await })
                .map_err(|_| {
                    DecisionFailure::Failed(format!(
                        "the decision's deadline passed while another call staged {}",
                        adapter.uri
                    ))
                })?;
            if !restage && staged.contains(&key) {
                ensured.push(warm());
                continue;
            }
            self.within()?;
            let containment = self
                .stager
                .containment(self.target)
                .map_err(DecisionFailure::Unanswerable)?;
            let colocated = self.target.colocated_with_runner();
            let limit = self.within()?;
            let granted = self.adapters.handle.block_on(async {
                tokio::time::timeout(
                    limit,
                    grants(
                        self.orch,
                        &self.adapters.actor,
                        adapter,
                        colocated,
                        holder_of(self.target),
                        self.deadline,
                    ),
                )
                .await
            });
            let files = match granted.map_err(|_| {
                DecisionFailure::Failed(
                    "the decision's deadline passed while its adapter grants were minted".into(),
                )
            })?? {
                Granted::Files(files) => files,
                Granted::Changed => {
                    return Err(DecisionFailure::Unanswerable(format!(
                        "{}: the prefix changed while staging; retry",
                        adapter.uri
                    )))
                }
            };
            let within = self.within()?;
            let request = AdapterStageRequest {
                deployment: self.host.deployment.clone(),
                content_key: adapter.content_key.clone(),
                files,
                deadline_ms: u64::try_from(within.as_millis()).unwrap_or(u64::MAX),
            };
            match self
                .stager
                .stage(self.target, request, within)
                .map_err(|why| {
                    DecisionFailure::Failed(format!(
                        "{} could not stage {}: {why}",
                        self.host.executor, adapter.uri
                    ))
                })? {
                AdapterStageOutcome::Staged { .. } => {}
                AdapterStageOutcome::Failed { reason } => {
                    return Err(DecisionFailure::Failed(format!(
                        "{} could not stage {}: {reason}",
                        self.host.executor, adapter.uri
                    )))
                }
            }
            let reload_within = self.within()?.min(RELOAD_TIMEOUT);
            let discovered = self
                .stager
                .reload(&adapter.content_key, reload_within)
                .map_err(|why| {
                    DecisionFailure::Failed(format!(
                        "deployment {} did not reload its adapters: {why}",
                        self.host.deployment
                    ))
                })?;
            if !discovered.contains(&adapter.content_key) {
                return Err(DecisionFailure::Unanswerable(format!(
                    "deployment {}'s oMLX does not see <inference_dir>/adapters; restart it so its start script is re-rendered",
                    self.host.deployment
                )));
            }
            staged.insert(key);
            ensured.push(Ensured {
                staged: if restage {
                    AdapterStaging::Restaged
                } else {
                    AdapterStaging::Cold
                },
                containment,
            });
        }
        Ok(ensured)
    }
}
