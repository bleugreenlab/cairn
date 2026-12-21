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

use super::decide::DecisionFailure;
use super::inference_route::AdapterHost;
use super::Orchestrator;
use crate::buckets::{BucketActor, BucketError, GrantHolder, TicketTarget, Transfer};
use crate::callback::types::McpCallbackRequest;
use crate::fleet::containment_gate::{self, EdgeWitness};
use crate::models::decision::DecisionQuestion;
use cairn_common::identity::PrincipalRef;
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
pub(crate) struct PinnedFile {
    pub relpath: String,
    pub path: String,
    pub sha256: String,
    pub size: u64,
    pub object_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedAdapter {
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

pub(crate) struct BucketAdapters {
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
pub(crate) struct StagedAdapters {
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

    fn gate(&self, key: &StagedKey) -> StageGate {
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

pub(crate) fn names_bucket_uri(adapter: Option<&str>, questions: &[DecisionQuestion]) -> bool {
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
            "`{uri}` is not a thread bucket prefix: name cairn://p/<project>/<thread>/buckets/<bucket>/<prefix>"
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

pub(crate) fn adapter_problems(
    adapter: Option<&str>,
    questions: &[DecisionQuestion],
) -> Vec<String> {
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

pub(crate) async fn resolve(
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

pub(crate) fn admit(host: &AdapterHost, resolved: &[ResolvedAdapter]) -> Result<(), String> {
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

pub(crate) fn inference_containment(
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

pub(crate) struct Staging {
    pub uses: Vec<AdapterUse>,
    pub containment: Vec<EdgeWitness>,
    pub target: AdapterStageTarget,
}

impl Orchestrator {
    pub(crate) fn stage_bucket_adapters(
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
                handle.block_on(containment_gate::paired_host_containment(self, dedicated)),
            ),
        };
        verdict.map_err(|evidence| {
            format!(
                "{name} cannot keep cells out of its inference directory ({evidence}), so bucket adapters are not staged there"
            )
        })
    }

    fn head_containment(&self, head: &str) -> Result<Vec<EdgeWitness>, String> {
        let inspection = self
            .fleet
            .inspect_executors(cairn_fleet::unix_time_ms())
            .into_iter()
            .find(|inspection| inspection.name.eq_ignore_ascii_case(head));
        match &inspection {
            None => Err("it is not attached".to_string()),
            Some(inspection) => {
                inference_containment(&inspection.health.advertisement.capabilities.os, |edge| {
                    containment_gate::edge_refused(inspection, edge)
                })
            }
        }
    }
}

pub(crate) trait AdapterStager {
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

enum Granted {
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

async fn grants(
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

pub(crate) struct AdapterCall<'a> {
    pub orch: &'a Orchestrator,
    pub adapters: &'a BucketAdapters,
    pub host: &'a AdapterHost,
    pub endpoint: &'a str,
    pub stager: &'a dyn AdapterStager,
    pub deadline: Option<Instant>,
    pub containment: &'a [EdgeWitness],
    pub target: &'a AdapterStageTarget,
}

pub(crate) struct Ensured {
    pub staged: AdapterStaging,
    pub containment: Vec<EdgeWitness>,
}

impl AdapterCall<'_> {
    pub(crate) fn journal(&self, ensured: &[Ensured]) -> Result<Vec<AdapterUse>, DecisionFailure> {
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

    pub(crate) fn ensure(&self, force: &HashSet<String>) -> Result<Vec<Ensured>, DecisionFailure> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buckets::tests::{callback, fixture, sql, upload};
    use crate::models::decision::QuestionKind;
    use cairn_common::authorization::AuthorityMutation::{Create, Update};
    use cairn_core_base::storage::RowExt;

    const URI: &str = "cairn://p/project/devops/buckets/data/gate";
    const CONFIG: &[u8] =
        br#"{"base_model_name_or_path":"/Users/dev/models/Inkling-2-Mini-oQ4e-mtp/"}"#;

    fn question(name: &str, adapter: Option<&str>) -> DecisionQuestion {
        DecisionQuestion {
            name: name.into(),
            instructions: "Is it?".into(),
            kind: QuestionKind::Predicate,
            adapter: adapter.map(str::to_string),
        }
    }

    fn caller(run: &str) -> DecideCaller {
        DecideCaller {
            request: callback(run),
            project_key: Some("project".into()),
        }
    }

    async fn bundle(orch: &Orchestrator, prefix: &str, weights: &[u8]) {
        upload(
            orch,
            "thread-run",
            "b1",
            &format!("{prefix}/adapter_config.json"),
            Create,
            CONFIG,
        )
        .await
        .unwrap();
        upload(
            orch,
            "thread-run",
            "b1",
            &format!("{prefix}/adapter_model.safetensors"),
            Create,
            weights,
        )
        .await
        .unwrap();
    }

    async fn events(orch: &Orchestrator, kind: &str) -> Vec<String> {
        orch.db
            .local
            .query_all(
                "SELECT scope_json FROM object_grant_events WHERE kind = ?1 ORDER BY id",
                vec![crate::buckets::text(kind)],
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    async fn used_reasons(orch: &Orchestrator) -> Vec<String> {
        orch.db
            .local
            .query_all(
                "SELECT reason FROM object_grant_events WHERE kind = 'used' ORDER BY id",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    async fn all_rows(orch: &Orchestrator) -> String {
        orch.db
            .local
            .query_all(
                "SELECT coalesce(principal_json,'') || coalesce(scope_json,'') || coalesce(reason,'') FROM object_grant_events",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .join("\n")
    }

    async fn resolved(
        orch: &Orchestrator,
        run: &str,
        uri: &str,
    ) -> Result<BucketAdapters, DecisionFailure> {
        let mut adapter = Some(uri.to_string());
        let mut questions = vec![question("q", None)];
        resolve(orch, Some(&caller(run)), &mut adapter, &mut questions)
            .await
            .map(Option::unwrap)
    }

    fn refusal(result: Result<BucketAdapters, DecisionFailure>) -> String {
        match result {
            Err(DecisionFailure::Unanswerable(text)) => text,
            other => panic!("{other:?}"),
        }
    }

    fn host(engine: Option<cairn_inference::profile::Server>, keyed: bool) -> AdapterHost {
        AdapterHost {
            executor: "bginf-studio".into(),
            deployment: "inkling-2-mini-4bit-omlx".into(),
            model_names: vec![
                "thinkingmachines/Inkling-2-Mini".into(),
                "mlx-community/Inkling-2-Mini-oQ4e-mtp".into(),
            ],
            engine,
            native: true,
            keyed,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_that_expires_behind_another_stage_mints_nothing_and_sends_nothing() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
        let key = (
            ENDPOINT.to_string(),
            adapters.resolved[0].content_key.clone(),
        );
        let gate = orch.decision_staged_adapters.gate(&key);
        let held = gate.lock().await;
        let issued = events(&orch, "issued").await.len();
        let worker = orch.clone();
        let (refused, stager) = tokio::task::spawn_blocking(move || {
            let stager = Scripted::default();
            let deadline = Some(Instant::now() + Duration::from_millis(100));
            let refused =
                run_call_until(&worker, &adapters, &stager, &HashSet::new(), deadline).unwrap_err();
            (refused, stager)
        })
        .await
        .unwrap();
        drop(held);
        assert!(
            matches!(&refused, DecisionFailure::Failed(text) if text.contains("deadline passed")),
            "{refused:?}"
        );
        assert!(stager.staged.lock().unwrap().is_empty());
        assert!(stager.reloads.lock().unwrap().is_empty());
        assert_eq!(
            events(&orch, "issued").await.len(),
            issued,
            "no grant was minted"
        );
    }

    #[test]
    fn only_a_route_carrying_its_deployments_key_is_keyed() {
        use super::super::inference_route::route_carries_key;
        use cairn_common::executor_protocol::DeploymentApiKey;
        let key = DeploymentApiKey::new("secret".into());
        let carrying = vec![("Authorization".to_string(), key.bearer())];
        assert!(route_carries_key(&carrying, Some(&key)));
        assert!(!route_carries_key(&[], Some(&key)));
        assert!(!route_carries_key(&carrying, None));
        let other = vec![("authorization".to_string(), "Bearer other".to_string())];
        assert!(!route_carries_key(&other, Some(&key)));
    }

    #[test]
    fn reserved_names_and_malformed_uris_are_refused_where_they_are_written() {
        let problems = adapter_problems(
            Some("bucket-0123456789abcdef"),
            &[
                question("a", Some("bucket-anything")),
                question("b", Some("dinkling-gate25")),
                question("c", Some("cairn://p/project/devops/buckets/data")),
                question("d", Some(URI)),
            ],
        );
        assert_eq!(problems.len(), 3, "{problems:?}");
        assert!(problems[0]
            .starts_with("adapter `bucket-0123456789abcdef`: `bucket-…` names are reserved"));
        assert!(problems[1].starts_with("question 'a' adapter"));
        assert!(
            problems[2].contains("names a whole bucket"),
            "{}",
            problems[2]
        );
        assert!(names_bucket_uri(None, &[question("d", Some(URI))]));
        assert!(!names_bucket_uri(Some("dinkling-gate25"), &[]));
    }

    #[tokio::test]
    async fn a_uri_needs_a_calling_run_in_its_own_project() {
        let (orch, _) = fixture().await;
        let mut adapter = Some(URI.to_string());
        let refused = resolve(&orch, None, &mut adapter, &mut [])
            .await
            .err()
            .unwrap();
        assert_eq!(
            refused,
            DecisionFailure::Unanswerable("bucket adapters need a calling run".into())
        );
        let elsewhere = "cairn://p/other/devops/buckets/data/gate";
        let text = refusal(resolved(&orch, "thread-run", elsewhere).await);
        assert!(
            text.contains("only from its own project (project)"),
            "{text}"
        );
        assert!(
            all_rows(&orch).await.is_empty(),
            "nothing was listed or journaled"
        );
    }

    #[tokio::test]
    async fn a_bundle_resolves_to_its_content_key_pinned_to_the_live_bindings() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        bundle(&orch, "gate2", b"other weights").await;
        let mut adapter = None;
        let second = format!("{URI}2");
        let mut questions = vec![
            question("a", Some(URI)),
            question("b", Some(&second)),
            question("c", Some("dinkling-gate25")),
        ];
        let adapters = resolve(
            &orch,
            Some(&caller("thread-run")),
            &mut adapter,
            &mut questions,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(adapters.resolved.len(), 2);
        let first = adapters
            .resolved
            .iter()
            .find(|resolved| resolved.uri == URI)
            .unwrap();
        assert!(adapter_bundle::is_content_key(&first.content_key));
        assert_eq!(first.questions, vec!["a".to_string()]);
        assert_eq!(first.files.len(), 2);
        assert_eq!(
            first.declared_bases,
            vec!["/Users/dev/models/Inkling-2-Mini-oQ4e-mtp/".to_string()]
        );
        assert_eq!(
            questions[0].adapter.as_deref(),
            Some(first.content_key.as_str())
        );
        assert_ne!(questions[0].adapter, questions[1].adapter);
        assert!(adapter_bundle::is_content_key(
            questions[1].adapter.as_deref().unwrap()
        ));
        assert_eq!(questions[2].adapter.as_deref(), Some("dinkling-gate25"));
        assert_eq!(
            events(&orch, "served").await.len(),
            2,
            "each config read is served"
        );
    }

    #[tokio::test]
    async fn restricted_buckets_are_refused_and_confidential_ones_staged() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        sql(
            &orch,
            "UPDATE buckets SET sensitivity = 'confidential' WHERE id = 'b1'",
        )
        .await;
        resolved(&orch, "thread-run", URI).await.unwrap();
        sql(
            &orch,
            "UPDATE buckets SET sensitivity = 'restricted' WHERE id = 'b1'",
        )
        .await;
        let text = refusal(resolved(&orch, "thread-run", URI).await);
        assert!(text.contains("restricted bucket"), "{text}");
    }

    #[tokio::test]
    async fn an_unauthorized_caller_learns_nothing_about_sensitivity() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        let open = refusal(resolved(&orch, "other-run", URI).await);
        sql(
            &orch,
            "UPDATE buckets SET sensitivity = 'restricted' WHERE id = 'b1'",
        )
        .await;
        let restricted = refusal(resolved(&orch, "other-run", URI).await);
        assert_eq!(open, restricted);
        assert!(!open.contains("restricted"), "{open}");
        assert!(events(&orch, "served").await.is_empty());
        assert!(events(&orch, "used").await.is_empty());
    }

    #[tokio::test]
    async fn a_prefix_holding_anything_else_is_refused() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        upload(&orch, "thread-run", "b1", "gate/model.pkl", Create, b"x")
            .await
            .unwrap();
        let text = refusal(resolved(&orch, "thread-run", URI).await);
        assert!(
            text.contains("`model.pkl` is not part of an adapter bundle"),
            "{text}"
        );
    }

    #[test]
    fn only_a_keyed_omlx_deployment_on_the_adapters_own_base_is_admitted() {
        use cairn_inference::profile::Server;
        let adapter = |base: &str| ResolvedAdapter {
            uri: URI.into(),
            bucket_id: "b1".into(),
            prefix: vec!["gate".into()],
            content_key: "bucket-0123456789abcdef".into(),
            digest: "0".repeat(64),
            files: Vec::new(),
            declared_bases: vec![base.into()],
            total_bytes: 0,
            questions: Vec::new(),
        };
        let gate25 = adapter("/Users/dev/models/Inkling-2-Mini-oQ4e-mtp/");
        admit(
            &host(Some(Server::Omlx), true),
            std::slice::from_ref(&gate25),
        )
        .unwrap();
        let container = AdapterHost {
            native: false,
            ..host(Some(Server::Omlx), true)
        };
        assert!(admit(&container, std::slice::from_ref(&gate25)).is_err());
        let keyless = "this deployment's engine has no API key, so anything that can reach it could use a staged adapter";
        for (engine, keyed) in [
            (Some(Server::MlxLm), true),
            (Some(Server::Omlx), false),
            (None, true),
        ] {
            assert_eq!(
                admit(&host(engine, keyed), std::slice::from_ref(&gate25)).unwrap_err(),
                keyless
            );
        }
        let base = admit(
            &host(Some(Server::Omlx), true),
            &[adapter("/Users/dev/models/Inkling-2-Mini-Base")],
        )
        .unwrap_err();
        assert!(
            base.contains("was trained on `inkling-2-mini-base`"),
            "{base}"
        );
        assert!(
            base.contains("`mlx-community/Inkling-2-Mini-oQ4e-mtp`"),
            "{base}"
        );
    }

    #[test]
    fn a_head_is_eligible_only_with_its_platforms_containment_evidence() {
        let every = |edge| Ok(witness_of(edge));
        let tls_unmeasured = |edge| match edge {
            EdgeId::KernelTlsAttach => Err("KernelTlsAttach unmeasured".to_string()),
            edge => Ok(witness_of(edge)),
        };
        let mask_ambient = |edge| match edge {
            EdgeId::ExecutorInferenceRead => Err("reads Ambient".to_string()),
            edge => Ok(witness_of(edge)),
        };
        assert_eq!(inference_containment("macos", every), Ok(vec![witness()]));
        assert_eq!(
            inference_containment("macos", tls_unmeasured),
            Ok(vec![witness()])
        );
        assert_eq!(
            inference_containment("macos", mask_ambient),
            Err("reads Ambient".into())
        );
        assert_eq!(
            inference_containment("linux", every),
            Ok(vec![witness(), witness_of(EdgeId::KernelTlsAttach)])
        );
        assert_eq!(
            inference_containment("linux", tls_unmeasured),
            Err("KernelTlsAttach unmeasured".into())
        );
        assert_eq!(
            inference_containment("linux", mask_ambient),
            Err("reads Ambient".into())
        );
        assert!(inference_containment("windows", every).is_err());
    }

    fn witness() -> EdgeWitness {
        witness_of(EdgeId::ExecutorInferenceRead)
    }

    fn witness_of(edge: EdgeId) -> EdgeWitness {
        EdgeWitness {
            edge,
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            fingerprint: "f".into(),
            measured_at_unix_ms: 7,
        }
    }

    #[tokio::test]
    async fn grants_stop_at_the_deadline_before_minting() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
        let issued = events(&orch, "issued").await.len();
        let past = Instant::now().checked_sub(Duration::from_millis(1));
        assert!(past.is_some());
        let refused = grants(
            &orch,
            &adapters.actor,
            &adapters.resolved[0],
            true,
            None,
            past,
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(&refused, DecisionFailure::Failed(text) if text.contains("deadline passed")),
            "{refused:?}"
        );
        assert_eq!(events(&orch, "issued").await.len(), issued);
    }

    #[derive(Default)]
    struct Scripted {
        staged: Mutex<Vec<(String, Vec<StageFile>)>>,
        targets: Mutex<Vec<AdapterStageTarget>>,
        reloads: Mutex<Vec<String>>,
        gates: Mutex<std::collections::VecDeque<Result<Vec<EdgeWitness>, String>>>,
        gated: Mutex<usize>,
        fail: Option<String>,
        blind: bool,
    }

    impl AdapterStager for Scripted {
        fn containment(&self, _target: &AdapterStageTarget) -> Result<Vec<EdgeWitness>, String> {
            *self.gated.lock().unwrap() += 1;
            self.gates
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Ok(vec![witness()]))
        }

        fn stage(
            &self,
            target: &AdapterStageTarget,
            request: AdapterStageRequest,
            _within: Duration,
        ) -> Result<AdapterStageOutcome, String> {
            self.targets.lock().unwrap().push(target.clone());
            self.staged
                .lock()
                .unwrap()
                .push((request.content_key, request.files));
            Ok(match &self.fail {
                Some(reason) => AdapterStageOutcome::Failed {
                    reason: reason.clone(),
                },
                None => AdapterStageOutcome::Staged {
                    already_present: false,
                    bytes: 1,
                },
            })
        }

        fn reload(&self, content_key: &str, _within: Duration) -> Result<Vec<String>, String> {
            self.reloads.lock().unwrap().push(content_key.to_string());
            Ok(if self.blind {
                Vec::new()
            } else {
                vec![content_key.to_string()]
            })
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_paired_linux_head_whose_inference_enrollment_is_detached_is_refused_unstaged() {
        use cairn_common::executor_protocol::{MachineRole, RemotePlatform};
        use cairn_config::fleet::{FleetConfig, InferenceHostBinding, RemoteExecutorConfig};

        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
        let issued = events(&orch, "issued").await.len();
        let used = events(&orch, "used").await.len();

        let mut config = FleetConfig::default();
        for (id, account) in [("linux-head", "general"), ("linux-serving", "inference")] {
            let mut executor: RemoteExecutorConfig = serde_json::from_value(serde_json::json!({
                "host": "linux-head", "sshUser": account,
                "binaryPath": "/opt/cairn-exec", "cairnHome": format!("/home/{account}/.cairn"),
                "executorId": id, "deviceId": format!("{id}-device"),
                "displayName": id, "projectIds": []
            }))
            .unwrap();
            executor.platform = RemotePlatform::LinuxX86_64;
            config.remote_executors.insert(id.into(), executor);
            config
                .remote_host_identities
                .insert(id.into(), "physical-host".into());
        }
        config.set_machine_role("linux-serving", MachineRole::InferenceOnly);
        config.inference_host_bindings.insert(
            "linux-head".into(),
            InferenceHostBinding {
                general_device_id: "linux-head-device".into(),
                inference_executor_id: "linux-serving".into(),
                inference_device_id: "linux-serving-device".into(),
                host_identity: "physical-host".into(),
            },
        );
        assert_eq!(
            config.bound_inference_executor("linux-head"),
            Ok(Some("linux-serving"))
        );
        orch.fleet.hydrate_inference_routes(&config);

        let mut target = host(Some(cairn_inference::profile::Server::Omlx), true);
        target.executor = "linux-head".into();
        let worker = orch.clone();
        tokio::task::spawn_blocking(move || {
            let stager = Scripted::default();
            let result = worker
                .stage_bucket_adapters(&adapters, &target, ENDPOINT, &stager, None)
                .map(|staged| staged.uses);
            assert!(stager.staged.lock().unwrap().is_empty());
            assert!(stager.reloads.lock().unwrap().is_empty());
            assert_eq!(*stager.gated.lock().unwrap(), 0);
            assert!(
                matches!(&result, Err(DecisionFailure::Unanswerable(reason))
                    if reason == "linux-head cannot take bucket adapters: linux-head's inference-only enrollment linux-serving is not attached"),
                "{result:?}"
            );
        })
        .await
        .unwrap();
        assert_eq!(events(&orch, "issued").await.len(), issued);
        assert_eq!(events(&orch, "used").await.len(), used);
    }

    const ENDPOINT: &str = "http://10.20.20.42:8000/v1/systemone";

    fn run_call(
        orch: &Orchestrator,
        adapters: &BucketAdapters,
        stager: &Scripted,
        force: &HashSet<String>,
    ) -> Result<Vec<AdapterUse>, DecisionFailure> {
        run_call_until(orch, adapters, stager, force, None)
    }

    fn run_call_until(
        orch: &Orchestrator,
        adapters: &BucketAdapters,
        stager: &Scripted,
        force: &HashSet<String>,
        deadline: Option<Instant>,
    ) -> Result<Vec<AdapterUse>, DecisionFailure> {
        let head = AdapterStageTarget::Head {
            executor: "bginf-studio".into(),
            colocated_with_runner: true,
        };
        run_call_on(orch, adapters, stager, force, deadline, &head)
    }

    fn run_call_on(
        orch: &Orchestrator,
        adapters: &BucketAdapters,
        stager: &Scripted,
        force: &HashSet<String>,
        deadline: Option<Instant>,
        target: &AdapterStageTarget,
    ) -> Result<Vec<AdapterUse>, DecisionFailure> {
        let host = host(Some(cairn_inference::profile::Server::Omlx), true);
        let containment = [witness()];
        let call = AdapterCall {
            orch,
            adapters,
            host: &host,
            endpoint: ENDPOINT,
            stager,
            deadline,
            containment: &containment,
            target,
        };
        let ensured = call.ensure(force)?;
        call.journal(&ensured)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_cold_call_stages_once_a_warm_one_stages_nothing_and_both_journal_a_use() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
        let key = adapters.resolved[0].content_key.clone();
        let worker = orch.clone();
        let (uses, stager, adapters) = tokio::task::spawn_blocking(move || {
            let stager = Scripted::default();
            let cold = run_call(&worker, &adapters, &stager, &HashSet::new()).unwrap();
            let warm = run_call(&worker, &adapters, &stager, &HashSet::new()).unwrap();
            let restaged =
                run_call(&worker, &adapters, &stager, &HashSet::from([key.clone()])).unwrap();
            ((cold, warm, restaged), stager, adapters)
        })
        .await
        .unwrap();
        let (cold, warm, restaged) = uses;
        assert_eq!(cold[0].staged, AdapterStaging::Cold);
        assert_eq!(warm[0].staged, AdapterStaging::Warm);
        assert_eq!(restaged[0].staged, AdapterStaging::Restaged);
        assert_eq!(stager.staged.lock().unwrap().len(), 2);
        assert_eq!(stager.reloads.lock().unwrap().len(), 2);
        let used = events(&orch, "used").await;
        assert_eq!(used.len(), 3, "every call journals its use, warm or cold");
        let scope: serde_json::Value = serde_json::from_str(&used[1]).unwrap();
        assert_eq!(scope["sha256"], cold[0].bundle_sha256.as_str());
        assert_eq!(
            scope["contentKey"],
            adapters.resolved[0].content_key.as_str()
        );
        assert_ne!(cold[0].use_id, warm[0].use_id);
        assert_eq!(warm[0].containment, vec![witness()]);
        assert_eq!(
            used_reasons(&orch).await,
            vec![witness().describe(); 3],
            "every use records the containment evidence as measured"
        );
        let file = stager.staged.lock().unwrap()[0].1[0].clone();
        let token = file
            .authorization
            .as_ref()
            .map(|header| header.expose().to_string())
            .unwrap();
        let rows = all_rows(&orch).await;
        let outcome = serde_json::to_string(&cold).unwrap();
        for secret in [token.as_str(), file.url.expose()] {
            assert!(!rows.contains(secret), "a grant reached the journal");
            assert!(!outcome.contains(secret), "a grant reached the outcome");
        }
    }

    fn dedicated_target() -> AdapterStageTarget {
        AdapterStageTarget::Dedicated(cairn_fleet::model_room::DedicatedStageTarget {
            host: "linux-head".into(),
            general: cairn_fleet::model_room::ColocatedEnrollment {
                executor_id: "linux-head".into(),
                device_id: "linux-head-device".into(),
            },
            session: cairn_fleet::model_room::InferenceWitnessSession {
                executor_id: "linux-serving".into(),
                device_id: "linux-serving-device".into(),
                generation: 4,
                build: "b".into(),
            },
            colocated_with_runner: true,
            group: Vec::new(),
        })
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn evidence_gone_stale_before_a_stage_mints_nothing_and_sends_nothing() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
        let issued = events(&orch, "issued").await.len();
        let used = events(&orch, "used").await.len();
        let worker = orch.clone();
        let (refused, stager) = tokio::task::spawn_blocking(move || {
            let stager = Scripted::default();
            stager.gates.lock().unwrap().push_back(Err(
                "linux-head cannot keep cells out of its inference directory (stale), so bucket adapters are not staged there".into(),
            ));
            let target = dedicated_target();
            let refused =
                run_call_on(&worker, &adapters, &stager, &HashSet::new(), None, &target)
                    .unwrap_err();
            (refused, stager)
        })
        .await
        .unwrap();
        assert!(
            matches!(&refused, DecisionFailure::Unanswerable(text) if text.contains("(stale)")),
            "{refused:?}"
        );
        assert_eq!(
            *stager.gated.lock().unwrap(),
            1,
            "re-gated before the stage"
        );
        assert!(stager.staged.lock().unwrap().is_empty());
        assert_eq!(events(&orch, "issued").await.len(), issued);
        assert_eq!(events(&orch, "used").await.len(), used, "nothing was used");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dedicated_stage_names_the_inference_executor_as_holder() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
        let issued_before = events(&orch, "issued").await.len();
        let worker = orch.clone();
        let fresh = EdgeWitness {
            fingerprint: "at the stage".into(),
            ..witness()
        };
        let gate = fresh.clone();
        let (uses, stager) = tokio::task::spawn_blocking(move || {
            let stager = Scripted::default();
            stager.gates.lock().unwrap().push_back(Ok(vec![gate]));
            let target = dedicated_target();
            let uses =
                run_call_on(&worker, &adapters, &stager, &HashSet::new(), None, &target).unwrap();
            (uses, stager)
        })
        .await
        .unwrap();
        assert_eq!(uses[0].staged, AdapterStaging::Cold);
        assert_eq!(*stager.targets.lock().unwrap(), vec![dedicated_target()]);
        assert_eq!(
            uses[0].containment,
            vec![fresh.clone()],
            "the stage's own gate"
        );
        assert_eq!(used_reasons(&orch).await, vec![fresh.describe()]);
        let holder = uses[0].holder.clone().unwrap();
        assert_eq!(holder.executor_id, "linux-serving");
        assert_eq!(holder.generation, 4);
        assert_eq!(
            holder.principal,
            PrincipalRef::Machine {
                device_id: "linux-serving-device".into()
            }
        );
        let expected = serde_json::to_value(&holder).unwrap();
        let used = events(&orch, "used").await;
        let issued = events(&orch, "issued").await;
        assert!(issued.len() > issued_before);
        for scope in used.iter().chain(&issued[issued_before..]) {
            let scope: serde_json::Value = serde_json::from_str(scope).unwrap();
            assert_eq!(scope["holder"], expected, "{scope}");
        }
        let file = stager.staged.lock().unwrap()[0].1[0].clone();
        let rows = all_rows(&orch).await;
        assert!(
            !rows.contains(file.url.expose()),
            "a grant reached the journal"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_or_unseen_stage_refuses_and_a_moved_binding_stages_nothing() {
        let (orch, _) = fixture().await;
        bundle(&orch, "gate", b"weights").await;
        let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
        let worker = orch.clone();
        let (failed, blind, adapters) = tokio::task::spawn_blocking(move || {
            let failing = Scripted {
                fail: Some("sha mismatch".into()),
                ..Scripted::default()
            };
            let failed = run_call(&worker, &adapters, &failing, &HashSet::new()).unwrap_err();
            let unseen = Scripted {
                blind: true,
                ..Scripted::default()
            };
            let blind = run_call(&worker, &adapters, &unseen, &HashSet::new()).unwrap_err();
            (failed, blind, adapters)
        })
        .await
        .unwrap();
        assert!(
            matches!(&failed, DecisionFailure::Failed(text) if text.contains("sha mismatch")),
            "{failed:?}"
        );
        assert!(
            matches!(&blind, DecisionFailure::Unanswerable(text) if text.contains("restart it so its start script is re-rendered")),
            "{blind:?}"
        );

        upload(
            &orch,
            "thread-run",
            "b1",
            "gate/adapter_model.safetensors",
            Update,
            b"newer weights",
        )
        .await
        .unwrap();
        let worker = orch.clone();
        let (moved, stager) = tokio::task::spawn_blocking(move || {
            let stager = Scripted::default();
            (
                run_call(&worker, &adapters, &stager, &HashSet::new()).unwrap_err(),
                stager,
            )
        })
        .await
        .unwrap();
        assert!(
            matches!(&moved, DecisionFailure::Unanswerable(text) if text.ends_with("the prefix changed while staging; retry")),
            "{moved:?}"
        );
        assert!(stager.staged.lock().unwrap().is_empty());
    }
}
