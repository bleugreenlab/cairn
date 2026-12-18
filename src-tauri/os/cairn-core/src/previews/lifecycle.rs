//! Main's preview service: starts, follows and stops branch previews
//! (`docs/previews.md`).
//!
//! A preview is one residency on the colocated executor, held under
//! [`ResidencyHolder::BranchPreview`], whose cell is the branch's checkout at
//! its head. Vite runs there as the resident `vite`; a branch that changes the
//! backend also runs its own `cairn-orch --preview` there as `runner`. UI-only
//! branches share one runner built from main, held in a residency of its own
//! per project. Every runner runs over its own copy-on-write clone of the
//! newest sanitized seed, in a home under `<build root>/previews` with a fresh
//! `mcp_auth_secret` and nothing else of the operator's.
//!
//! The durable record is [`super::store`]; what lives only in this process is
//! the handles a live preview needs to be stopped (its fence, ports, home and
//! log tail). A runner that restarts therefore stops every preview its
//! predecessor left ([`sweep_startup`]) rather than adopting them.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex as StdMutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cairn_common::cow::{self, CloneOptions};
use cairn_common::executor_protocol::{
    CellCommandClass, CellOutcome, CellRequest, CellUnavailableReason, CommandStop,
    OwnerDeathPolicy, PeerFeature, PersistentCellState, PlacementMobility, PlacementWorkClass,
    PreviewProcessRole, PreviewSandbox, ProcessBatch, ProcessBatchExecution, ProcessBatchItem,
    ProcessBatchItemOutcome, ProcessSandboxMode, RepositoryLocator, ResidencyAcquireRequest,
    ResidencyFence, ResidencyFootprint, ResidencyHolder, ResidencyOperation, ResidencyResult,
    ResidentProcessCwdRoot, ResidentProcessEventKind, ResidentProcessIoMode, ResidentProcessKind,
    ResidentProcessSpec, ResidentProcessStatus, ResidentStreamFraming, ResourceReservation,
    ResourceReservationSource, SandboxDenial,
};
use cairn_common::wire_vocabulary::CellPriority;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{watch, Mutex};

use super::build;
use super::runner::is_preview_runner;
use super::seed::{SeedManifest, SEED_DB, SEED_MANIFEST};
use super::select::{self, RunnerChoice};
pub use super::store::Route;
use super::store::{self, EventKind, PreviewEvent, PreviewRecord};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

/// UI-only previews held at once: bound by memory, one Vite on the full
/// checkout being a 2.1 GB footprint.
pub const UI_ONLY_CAP: usize = 4;
/// Previews with their own runner held at once.
pub const RUST_TOUCHING_CAP: usize = 3;
/// How long a preview nobody reads, writes or opens stays up.
pub const IDLE_AFTER: Duration = Duration::from_secs(30 * 60);
/// How often the idle sweep looks.
pub const IDLE_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

const VITE_KEY: &str = "vite";
const RUNNER_KEY: &str = "runner";
const RENEW_INTERVAL: Duration = Duration::from_secs(10);
const LEASE_TIMEOUT_MS: u64 = 30_000;
const RECLAIM_GRACE_MS: u64 = 10_000;
/// One Vite on the full checkout, measured.
const VITE_MEMORY_BYTES: u64 = 2_100 * 1024 * 1024;
const RUNNER_MEMORY_BYTES: u64 = 1024 * 1024 * 1024;
const CHECKOUT_DISK_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// Ports previews serve on, chosen within by a digest of the `preview:` key.
const PORT_RANGE: std::ops::Range<u16> = 47_100..47_400;
const READY_TIMEOUT: Duration = Duration::from_secs(180);
const PORT_RELEASE_TIMEOUT: Duration = Duration::from_secs(5);
const BUILD_TIMEOUT_MS: u64 = 90 * 60 * 1000;
const PLACEMENT_WAIT_MS: u64 = 15 * 60 * 1000;
const INSTALL_TIMEOUT_MS: u64 = 20 * 60 * 1000;
const LOG_TAIL: usize = 200;
/// What makes a seed, named where a preview has none.
const SEED_COMMAND: &str = "bun scripts/db-census-window.ts --kind preview-seed --source ~/.cairn --log <runner log> --report <report.json> --clone-helper <db-census-clone> -- <main's cairn-orch> preview-seed --source {clone} --out <build root>/previews/seeds/<stamp>";

/// Who asked for a preview, as `preview_events.source` spells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PreviewSource {
    Agent,
    Resource,
    PrCard,
}

impl PreviewSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Resource => "resource",
            Self::PrCard => "pr_card",
        }
    }
}

/// Start a branch's preview, or join the one already running.
#[derive(Debug, Clone)]
pub struct EnsureRequest {
    pub project_id: String,
    pub branch: String,
    pub issue_id: Option<String>,
    /// The node whose resource asked; `cairn:~/preview` resolves through it.
    pub job_id: Option<String>,
    /// Empty keeps the routes the preview already has.
    pub routes: Vec<Route>,
    pub source: PreviewSource,
    pub actor: Option<String>,
}

/// How long the parts of a start took. The build width is the job count
/// admission granted the build, quoted with its time.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewTimings {
    pub build_ms: Option<u64>,
    pub build_width: Option<u32>,
    pub install_ms: Option<u64>,
    pub vite_ready_ms: Option<u64>,
    pub runner_ready_ms: Option<u64>,
}

/// A preview as its resource shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewView {
    pub id: String,
    pub project_id: String,
    pub branch: String,
    pub issue_id: Option<String>,
    /// `building`, `starting`, `ready`, `failed` or `stopped`.
    pub state: String,
    /// `branch` or `cairn` when launch failed, or `cairn` for a capture outage.
    pub failure_attribution: Option<String>,
    pub failure: Option<PreviewFailure>,
    /// `shared` or `branch`.
    pub runner_kind: String,
    pub runner_commit: Option<String>,
    pub commit_id: Option<String>,
    pub url: Option<String>,
    pub routes: Vec<Route>,
    pub seed_built_at: Option<u64>,
    /// The installed runner's seed refresh, when this runner owes the seed.
    pub seed_refresh: Option<super::refresh::SeedRefreshStatus>,
    pub started_at: u64,
    pub ready_at: Option<u64>,
    pub stopped_at: Option<u64>,
    pub stop_reason: Option<String>,
    /// When an untouched live preview is stopped; `None` once it has stopped.
    pub idle_deadline_unix_ms: Option<u64>,
    pub timings: PreviewTimings,
    pub log_tail: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewFailure {
    pub summary: String,
    pub sections: Vec<FailureSection>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureSection {
    pub header: String,
    pub body: String,
}

#[derive(Debug, thiserror::Error)]
pub enum PreviewError {
    /// Previews cannot run here, or the request is not one this service takes.
    #[error("{0}")]
    Refused(String),
    #[error("this project has no preview of {branch}")]
    NotFound { branch: String },
    #[error("{0}")]
    Store(String),
}

/// Who a failure belongs to: the branch's own code, or Cairn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attribution {
    Branch,
    Cairn,
}

impl Attribution {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Branch => "branch",
            Self::Cairn => "cairn",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{summary}")]
struct Failure {
    attribution: Attribution,
    summary: String,
    sections: Vec<FailureSection>,
}

pub(super) fn failure_summary(message: &str) -> String {
    let line = message.split(['\r', '\n']).next().unwrap_or_default();
    match line.char_indices().nth(400) {
        Some(_) => line.chars().take(399).chain(std::iter::once('…')).collect(),
        None => line.to_owned(),
    }
}

impl Failure {
    fn new(attribution: Attribution, message: impl Into<String>) -> Self {
        let message = message.into();
        let summary = failure_summary(&message);
        let mut failure = Self {
            attribution,
            summary,
            sections: Vec::new(),
        };
        if let Some((_, details)) = message.split_once(['\r', '\n']) {
            failure.add_section("details", details.trim_start_matches('\n'));
        } else if failure.summary != message {
            failure.add_section("details", &message);
        }
        failure
    }

    fn add_section(&mut self, header: impl Into<String>, output: &str) {
        let body = output_tail(output);
        if !body.is_empty() {
            self.sections.push(FailureSection {
                header: header.into(),
                body,
            });
        }
    }
}

fn cairn_failure(message: impl Into<String>) -> Failure {
    Failure::new(Attribution::Cairn, message)
}

fn branch_failure(message: impl Into<String>) -> Failure {
    Failure::new(Attribution::Branch, message)
}

/// Which runner a preview talks to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunnerKind {
    Shared,
    Branch,
}

impl RunnerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Branch => "branch",
        }
    }

    fn of(choice: &RunnerChoice) -> Self {
        match choice {
            RunnerChoice::Shared => Self::Shared,
            RunnerChoice::Branch { .. } => Self::Branch,
        }
    }

    fn parse(value: &str) -> Self {
        if value == "branch" {
            Self::Branch
        } else {
            Self::Shared
        }
    }
}

// ---------------------------------------------------------------------------
// Pure rules: origins, caps, idleness, ports, placement roots, seeds.
// ---------------------------------------------------------------------------

/// A live preview's Vite origin, as the allowlists are computed from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveOrigin {
    pub kind: RunnerKind,
    pub origin: String,
}

/// Whose Origin allowlist is being computed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AllowlistFor {
    /// The operator's own runner. Previews never touch its allowlist.
    Live,
    /// The runner shared by UI-only previews.
    Shared,
    /// A branch's own runner, serving the preview with this origin.
    Branch { origin: String },
}

/// The browser origins a runner admits. The shared runner admits exactly the
/// live UI-only Vite origins; a branch runner admits its own Vite only; the
/// live runner is given none of them.
pub fn allowlist(target: &AllowlistFor, live: &[LiveOrigin]) -> BTreeSet<String> {
    match target {
        AllowlistFor::Live => BTreeSet::new(),
        AllowlistFor::Shared => live
            .iter()
            .filter(|preview| preview.kind == RunnerKind::Shared)
            .map(|preview| preview.origin.clone())
            .collect(),
        AllowlistFor::Branch { origin } => BTreeSet::from([origin.clone()]),
    }
}

/// A live preview as the caps see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapCandidate {
    pub id: String,
    pub kind: RunnerKind,
    pub touched_at: u64,
}

pub fn cap_for(kind: RunnerKind) -> usize {
    match kind {
        RunnerKind::Shared => UI_ONLY_CAP,
        RunnerKind::Branch => RUST_TOUCHING_CAP,
    }
}

/// The preview to stop so one more of `kind` fits: the least recently touched
/// of that kind, when that kind is at its cap. `None` when it fits already.
pub fn eviction_victim(live: &[CapCandidate], kind: RunnerKind) -> Option<String> {
    let same: Vec<&CapCandidate> = live.iter().filter(|preview| preview.kind == kind).collect();
    if same.len() < cap_for(kind) {
        return None;
    }
    same.into_iter()
        .min_by(|a, b| {
            a.touched_at
                .cmp(&b.touched_at)
                .then_with(|| a.id.cmp(&b.id))
        })
        .map(|preview| preview.id.clone())
}

/// When a preview last touched at `touched_at` stops for idleness.
pub fn idle_deadline(touched_at: u64) -> u64 {
    touched_at.saturating_add(IDLE_AFTER.as_millis() as u64)
}

pub fn is_idle(touched_at: u64, now: u64) -> bool {
    now >= idle_deadline(touched_at)
}

/// A free port for `key` (a `preview:` key): the range is entered at a digest
/// of the key, so a preview tends to get the same port each start, and walked
/// past ports another preview holds or something answers on.
pub fn allocate_port(key: &str, taken: &HashSet<u16>, in_use: impl Fn(u16) -> bool) -> Option<u16> {
    let span = PORT_RANGE.end - PORT_RANGE.start;
    let digest = Sha256::digest(key.as_bytes());
    let start = u16::from_be_bytes([digest[0], digest[1]]) % span;
    (0..span)
        .map(|offset| PORT_RANGE.start + (start + offset) % span)
        .find(|port| !taken.contains(port) && !in_use(*port))
}

/// Whether something accepts a connection on loopback `port`.
fn port_answers(port: u16) -> bool {
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    std::net::TcpStream::connect_timeout(&address, Duration::from_millis(150)).is_ok()
}

/// Where previews live: `<build root>/previews` on the colocated executor's
/// declared build root. Refused when no root is declared, when the root is
/// the Cairn home (the executor's default), or when it lies in the operator's
/// home: a preview's bytes never land on the home volume.
pub fn previews_root_for(
    build_root: Option<&Path>,
    cairn_home: &Path,
    operator_home: Option<&Path>,
) -> Result<PathBuf, String> {
    let Some(root) = build_root else {
        return Err("the colocated executor declares no build root, so previews have nowhere off the home volume to live; set one with `cairn executor build-root`".into());
    };
    if root.starts_with(cairn_home) || cairn_home.starts_with(root) {
        return Err(format!(
            "the colocated executor's build root {} is its home, and previews never live there",
            root.display()
        ));
    }
    if let Some(home) = operator_home {
        if root.starts_with(home) {
            return Err(format!(
                "the colocated executor's build root {} lies in the operator's home, and previews never live there",
                root.display()
            ));
        }
    }
    Ok(root.join("previews"))
}

/// The newest finished seed under `<previews root>/seeds`: a directory with
/// both its manifest and its database.
pub fn newest_seed(previews_root: &Path) -> Option<(PathBuf, SeedManifest)> {
    std::fs::read_dir(previews_root.join("seeds"))
        .ok()?
        .flatten()
        .filter(|entry| !entry.file_name().to_string_lossy().starts_with('.'))
        .map(|entry| entry.path())
        .filter(|dir| dir.join(SEED_DB).is_file())
        .filter_map(|dir| SeedManifest::read(&dir).map(|manifest| (dir, manifest)))
        .max_by_key(|(_, manifest)| manifest.built_at_unix_ms)
}

fn skipped_dir(name: &str) -> bool {
    name == "node_modules" || name == "target" || name.starts_with('.')
}

/// A checkout's dependency manifests: every `package.json` and `bun.lock`
/// outside `node_modules`, by path relative to `root`. A nested `bun.lock`
/// belongs to a separate install a lifecycle script may run (`cd api && bun
/// install`), so it is staged and cached like the root's.
pub fn dependency_manifests(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut pending = vec![(root.to_path_buf(), 0usize)];
    while let Some((dir, depth)) = pending.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                if depth < 6 && !skipped_dir(&name) {
                    pending.push((entry.path(), depth + 1));
                }
            } else if name == "package.json" || name == "bun.lock" {
                if let (Ok(relative), Ok(bytes)) = (
                    entry.path().strip_prefix(root).map(Path::to_path_buf),
                    std::fs::read(entry.path()),
                ) {
                    found.insert(relative.to_string_lossy().replace('\\', "/"), bytes);
                }
            }
        }
    }
    found
}

/// The `node_modules` directories of a checkout's packages (the root's and
/// each workspace's), relative to `root`.
fn node_modules_dirs(root: &Path) -> Vec<PathBuf> {
    dependency_manifests(root)
        .keys()
        .filter(|path| path.ends_with("package.json"))
        .filter_map(|path| {
            let package = Path::new(path).parent()?.to_path_buf();
            root.join(&package)
                .join("node_modules")
                .is_dir()
                .then(|| package.join("node_modules"))
        })
        .collect()
}

/// The networked cache fill: a scripts-off `bun install` in every staged
/// directory holding a `bun.lock`, so an install a lifecycle script starts
/// against a nested lockfile finds its tarballs in the cache too when the
/// confined step runs it without network.
fn dependency_cache_script(staged: &Path, manifests: &BTreeMap<String, Vec<u8>>) -> String {
    manifests
        .keys()
        .filter_map(|path| {
            if path == "bun.lock" {
                Some(staged.to_path_buf())
            } else {
                path.strip_suffix("/bun.lock").map(|dir| staged.join(dir))
            }
        })
        .map(|dir| {
            format!(
                "cd {} && bun install --frozen-lockfile --ignore-scripts",
                sh_quote(&dir.to_string_lossy())
            )
        })
        .collect::<Vec<_>>()
        .join(" && ")
}

fn sh_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn holder_for(preview_id: &str) -> ResidencyHolder {
    ResidencyHolder::BranchPreview {
        preview_id: preview_id.to_string(),
    }
}

fn shared_holder_id(project_id: &str) -> String {
    format!("shared-{project_id}")
}

// ---------------------------------------------------------------------------
// The service's in-process state.
// ---------------------------------------------------------------------------

type LogTail = Arc<StdMutex<VecDeque<String>>>;
type Exits = Arc<StdMutex<Vec<(String, Option<i32>)>>>;

/// What a live preview needs to be followed and stopped.
struct LivePreview {
    id: String,
    project_id: String,
    branch: String,
    source: PreviewSource,
    actor: Option<String>,
    kind: Option<RunnerKind>,
    fence: Option<ResidencyFence>,
    vite_port: Option<u16>,
    runner_port: Option<u16>,
    origin: Option<String>,
    /// A branch runner's home, deleted with the preview.
    runner_home: Option<PathBuf>,
    /// Vite's spec, to restart it over a new head.
    vite_spec: Option<ResidentProcessSpec>,
    timings: PreviewTimings,
    log: LogTail,
    exits: Exits,
    settled: watch::Sender<bool>,
    launch: Option<tokio::task::JoinHandle<()>>,
    keepalive: Option<tokio::task::JoinHandle<()>>,
    events: Option<crate::fleet::ResidentProcessSubscription>,
}

impl LivePreview {
    fn ports(&self) -> Vec<u16> {
        let own_runner = (self.kind == Some(RunnerKind::Branch))
            .then_some(self.runner_port)
            .flatten();
        self.vite_port.into_iter().chain(own_runner).collect()
    }
}

/// The runner built from main, shared by a project's UI-only previews.
struct SharedRunner {
    fence: ResidencyFence,
    port: u16,
    home: PathBuf,
    token: String,
    binary: PathBuf,
    backend_key: String,
    commit: String,
    seed_dir: PathBuf,
    origins: BTreeSet<String>,
    log: LogTail,
    keepalive: tokio::task::JoinHandle<()>,
    _events: crate::fleet::ResidentProcessSubscription,
}

#[derive(Default)]
struct Service {
    /// Live previews by id. Held only for short, non-blocking updates.
    live: Mutex<HashMap<String, LivePreview>>,
    /// Shared runners by project. Held across a shared runner's start, so its
    /// origin set changes one at a time.
    shared: Mutex<HashMap<String, SharedRunner>>,
    /// One preview build at a time.
    build: Mutex<()>,
}

static SERVICE: LazyLock<Service> = LazyLock::new(Service::default);

fn push_log(log: &LogTail, line: impl Into<String>) {
    let mut log = log.lock().unwrap();
    log.push_back(line.into());
    while log.len() > LOG_TAIL {
        log.pop_front();
    }
}

/// Add a line to a live preview's log tail; nothing when it is not live.
pub(super) async fn log_line(id: &str, line: String) {
    if let Some(live) = SERVICE.live.lock().await.get(id) {
        push_log(&live.log, line);
    }
}

/// Follow one residency's process output into a log tail, and note exits.
fn watch_processes(
    orch: &Orchestrator,
    fence: &ResidencyFence,
    log: LogTail,
    exits: Exits,
) -> crate::fleet::ResidentProcessSubscription {
    let holder = fence.holder.clone();
    let incarnation = fence.incarnation_id.clone();
    orch.fleet.subscribe_resident_process_events(move |event| {
        if event.holder != holder || event.incarnation_id != incarnation {
            return;
        }
        match event.event {
            ResidentProcessEventKind::Output { data, .. } => {
                for line in String::from_utf8_lossy(&data).lines() {
                    let line = line.trim_end();
                    if !line.is_empty() {
                        push_log(&log, format!("[{}] {line}", event.process_key));
                    }
                }
            }
            ResidentProcessEventKind::State {
                status: ResidentProcessStatus::Exited { exit_code, .. },
            } => {
                push_log(
                    &log,
                    format!("[{}] exited ({exit_code:?})", event.process_key),
                );
                exits
                    .lock()
                    .unwrap()
                    .push((event.process_key.clone(), exit_code));
            }
            _ => {}
        }
    })
}

fn spawn_keepalive(
    orch: &Orchestrator,
    fence: ResidencyFence,
    log: LogTail,
) -> tokio::task::JoinHandle<()> {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut renew = tokio::time::interval(RENEW_INTERVAL);
        renew.tick().await;
        loop {
            renew.tick().await;
            if let Err(diagnostic) = crate::fleet::residency::renew(&orch, &fence).await {
                tracing::warn!(holder = %fence.holder, %diagnostic, "preview residency renewal failed");
                push_log(
                    &log,
                    format!("[cairn] residency renewal failed: {diagnostic}"),
                );
            }
        }
    })
}

pub(crate) async fn capture_event_context(id: &str) -> (PreviewSource, Option<String>) {
    SERVICE
        .live
        .lock()
        .await
        .get(id)
        .map(|live| (live.source, live.actor.clone()))
        .unwrap_or((PreviewSource::Resource, None))
}

async fn update_live(id: &str, change: impl FnOnce(&mut LivePreview)) {
    if let Some(live) = SERVICE.live.lock().await.get_mut(id) {
        change(live);
    }
}

async fn taken_ports() -> HashSet<u16> {
    let mut taken: HashSet<u16> = SERVICE
        .live
        .lock()
        .await
        .values()
        .flat_map(|live| live.vite_port.into_iter().chain(live.runner_port))
        .collect();
    if let Ok(shared) = SERVICE.shared.try_lock() {
        taken.extend(shared.values().map(|runner| runner.port));
    }
    taken
}

// ---------------------------------------------------------------------------
// Public API.
// ---------------------------------------------------------------------------

fn refuse_in_preview_runner() -> Result<(), PreviewError> {
    if is_preview_runner() {
        return Err(PreviewError::Refused(
            "This is a branch preview: previews are started from Cairn itself, never from inside one.".into(),
        ));
    }
    Ok(())
}

fn named_routes(requested: &[Route], existing: Option<&PreviewRecord>) -> Vec<Route> {
    if !requested.is_empty() {
        requested.to_vec()
    } else {
        existing
            .map(|record| record.routes.clone())
            .unwrap_or_default()
    }
}

/// Start the branch's preview, or join the one already running, and wait up
/// to `wait` for it to be ready or failed. Idempotent: a second ensure of a
/// live preview updates its routes and touches it.
pub async fn ensure(
    orch: &Orchestrator,
    request: EnsureRequest,
    wait: Duration,
) -> Result<PreviewView, PreviewError> {
    refuse_in_preview_runner()?;
    if request.branch.trim().is_empty() {
        return Err(PreviewError::Refused("a preview names a branch".into()));
    }
    let db = &orch.db.local;
    let now = now_ms();
    let existing = store::load(db, &request.project_id, &request.branch)
        .await
        .map_err(PreviewError::Store)?;
    let routes = named_routes(&request.routes, existing.as_ref());

    let mut settled = {
        let mut live = SERVICE.live.lock().await;
        let running = existing
            .as_ref()
            .filter(|record| record.is_live())
            .and_then(|record| live.get(&record.id))
            .map(|preview| preview.settled.subscribe());
        match running {
            Some(settled) => {
                let mut record = existing.clone().expect("a running preview has a row");
                if record.routes != routes {
                    record.failure_attribution = None;
                    record.failure = None;
                }
                record.routes = routes;
                record.touched_at = now;
                record.issue_id = request.issue_id.clone().or(record.issue_id);
                record.job_id = request.job_id.clone().or(record.job_id);
                store::save(db, &record)
                    .await
                    .map_err(PreviewError::Store)?;
                settled
            }
            None => {
                let id = existing
                    .as_ref()
                    .map(|record| record.id.clone())
                    .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
                let record = PreviewRecord {
                    id: id.clone(),
                    project_id: request.project_id.clone(),
                    branch: request.branch.clone(),
                    issue_id: request
                        .issue_id
                        .clone()
                        .or_else(|| existing.as_ref().and_then(|r| r.issue_id.clone())),
                    job_id: request
                        .job_id
                        .clone()
                        .or_else(|| existing.as_ref().and_then(|r| r.job_id.clone())),
                    commit_id: None,
                    runner_kind: existing
                        .as_ref()
                        .map(|r| r.runner_kind.clone())
                        .unwrap_or_else(|| "shared".into()),
                    runner_commit: None,
                    backend_key: None,
                    state: "building".into(),
                    failure_attribution: None,
                    failure: None,
                    routes,
                    vite_port: None,
                    runner_port: None,
                    url: None,
                    seed_built_at: None,
                    started_at: now,
                    ready_at: None,
                    stopped_at: None,
                    stop_reason: None,
                    touched_at: now,
                };
                store::save(db, &record)
                    .await
                    .map_err(PreviewError::Store)?;
                record_event(
                    orch,
                    &record,
                    EventKind::Started,
                    request.source,
                    request.actor.clone(),
                    None,
                )
                .await;
                let (sender, receiver) = watch::channel(false);
                let mut preview = LivePreview {
                    id: id.clone(),
                    project_id: request.project_id.clone(),
                    branch: request.branch.clone(),
                    source: request.source,
                    actor: request.actor.clone(),
                    kind: None,
                    fence: None,
                    vite_port: None,
                    runner_port: None,
                    origin: None,
                    runner_home: None,
                    vite_spec: None,
                    timings: PreviewTimings::default(),
                    log: Arc::new(StdMutex::new(VecDeque::new())),
                    exits: Arc::new(StdMutex::new(Vec::new())),
                    settled: sender,
                    launch: None,
                    keepalive: None,
                    events: None,
                };
                let task_orch = orch.clone();
                let task_id = id.clone();
                preview.launch = Some(cairn_common::task::spawn(async move {
                    run_launch(&task_orch, &task_id).await;
                }));
                live.insert(id, preview);
                receiver
            }
        }
    };
    let _ = tokio::time::timeout(wait, settled.wait_for(|done| *done)).await;
    get(orch, &request.project_id, &request.branch)
        .await?
        .ok_or(PreviewError::NotFound {
            branch: request.branch,
        })
}

/// A branch's preview, live or as it last stood.
pub async fn get(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<Option<PreviewView>, PreviewError> {
    let Some(record) = store::load(&orch.db.local, project_id, branch)
        .await
        .map_err(PreviewError::Store)?
    else {
        return Ok(None);
    };
    Ok(Some(view(orch, record).await))
}

/// A project's previews, most recently touched first.
pub async fn list(orch: &Orchestrator, project_id: &str) -> Result<Vec<PreviewView>, PreviewError> {
    let records = store::list(&orch.db.local, project_id)
        .await
        .map_err(PreviewError::Store)?;
    let mut views = Vec::with_capacity(records.len());
    for record in records {
        views.push(view(orch, record).await);
    }
    Ok(views)
}

/// Stop the branch's preview and start it again from its head, keeping its
/// routes. Returns as soon as the new start is under way; an [`ensure`] joins
/// it and waits.
pub async fn restart(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<PreviewView, PreviewError> {
    refuse_in_preview_runner()?;
    let record = store::load(&orch.db.local, project_id, branch)
        .await
        .map_err(PreviewError::Store)?
        .ok_or_else(|| PreviewError::NotFound {
            branch: branch.to_string(),
        })?;
    let source = SERVICE
        .live
        .lock()
        .await
        .get(&record.id)
        .map(|live| live.source)
        .unwrap_or(PreviewSource::Resource);
    stop(orch, project_id, branch, "restart").await?;
    ensure(
        orch,
        EnsureRequest {
            project_id: project_id.to_string(),
            branch: branch.to_string(),
            issue_id: record.issue_id,
            job_id: record.job_id,
            routes: record.routes,
            source,
            actor: None,
        },
        Duration::ZERO,
    )
    .await
}

/// Stop the branch's preview: every process through the executor's TERM,
/// wait, KILL, its residency released, its runner home deleted and its ports
/// checked free. `None` when the branch never had one.
pub async fn stop(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    reason: &str,
) -> Result<Option<PreviewView>, PreviewError> {
    if is_preview_runner() {
        return Ok(None);
    }
    let Some(record) = store::load(&orch.db.local, project_id, branch)
        .await
        .map_err(PreviewError::Store)?
    else {
        return Ok(None);
    };
    let live = SERVICE.live.lock().await.remove(&record.id);
    let (source, actor) = live
        .as_ref()
        .map(|live| (live.source, live.actor.clone()))
        .unwrap_or((PreviewSource::Resource, None));
    let mut problems = Vec::new();
    if let Some(mut live) = live {
        if let Some(launch) = live.launch.take() {
            launch.abort();
        }
        problems = teardown(orch, live).await;
    }
    if record.state != "stopped" {
        let mut stopped = record.clone();
        stopped.state = "stopped".into();
        stopped.stopped_at = Some(now_ms());
        stopped.stop_reason = Some(reason.to_string());
        store::save(&orch.db.local, &stopped)
            .await
            .map_err(PreviewError::Store)?;
        let mut detail = serde_json::json!({ "reason": reason, "runnerKind": stopped.runner_kind });
        if !problems.is_empty() {
            detail["teardown"] = serde_json::json!(problems);
        }
        record_event(
            orch,
            &stopped,
            EventKind::Stopped,
            source,
            actor,
            Some(detail),
        )
        .await;
    }
    for problem in &problems {
        tracing::warn!(project_id, branch, %problem, "preview teardown was not verified");
    }
    get(orch, project_id, branch).await
}

/// A read or open of the preview: it extends the idle deadline.
pub async fn touch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<(), PreviewError> {
    store::touch(&orch.db.local, project_id, branch, now_ms())
        .await
        .map(|_| ())
        .map_err(PreviewError::Store)
}

/// Record that a ready preview was opened: the instrument's `opened` event,
/// which devops reads by its `source`. Opening is use, so it also touches the
/// preview. `false`, with nothing recorded, when the branch has no ready
/// preview to open.
pub async fn record_opened(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    source: PreviewSource,
    actor: Option<String>,
) -> Result<bool, PreviewError> {
    let Some(record) = store::load(&orch.db.local, project_id, branch)
        .await
        .map_err(PreviewError::Store)?
        .filter(|record| record.state == "ready")
    else {
        return Ok(false);
    };
    store::touch(&orch.db.local, project_id, branch, now_ms())
        .await
        .map_err(PreviewError::Store)?;
    record_event(orch, &record, EventKind::Opened, source, actor, None).await;
    Ok(true)
}

async fn view(orch: &Orchestrator, record: PreviewRecord) -> PreviewView {
    let (log_tail, live_timings) = match SERVICE.live.lock().await.get(&record.id) {
        Some(live) => (
            live.log.lock().unwrap().iter().cloned().collect(),
            Some(live.timings.clone()),
        ),
        None => (Vec::new(), None),
    };
    let timings = match live_timings {
        Some(timings) => timings,
        None => store::latest_event_detail(
            &orch.db.local,
            &record.project_id,
            &record.branch,
            EventKind::Ready,
            record.started_at,
        )
        .await
        .ok()
        .flatten()
        .and_then(|detail| serde_json::from_value(detail["timings"].clone()).ok())
        .unwrap_or_default(),
    };
    PreviewView {
        idle_deadline_unix_ms: record.is_live().then(|| idle_deadline(record.touched_at)),
        id: record.id,
        project_id: record.project_id,
        branch: record.branch,
        issue_id: record.issue_id,
        state: record.state,
        failure_attribution: record.failure_attribution,
        failure: record.failure,
        runner_kind: record.runner_kind,
        runner_commit: record.runner_commit,
        commit_id: record.commit_id,
        url: record.url,
        routes: record.routes,
        seed_built_at: record.seed_built_at,
        seed_refresh: orch.seed_refresh.status(),
        started_at: record.started_at,
        ready_at: record.ready_at,
        stopped_at: record.stopped_at,
        stop_reason: record.stop_reason,
        timings,
        log_tail,
    }
}

async fn record_event(
    orch: &Orchestrator,
    record: &PreviewRecord,
    kind: EventKind,
    source: PreviewSource,
    actor: Option<String>,
    detail: Option<serde_json::Value>,
) {
    let event = PreviewEvent {
        project_id: record.project_id.clone(),
        issue_id: record.issue_id.clone(),
        branch: record.branch.clone(),
        commit_id: record.commit_id.clone(),
        kind,
        actor,
        source: source.as_str(),
        detail,
        at: now_ms(),
    };
    if let Err(error) = store::record_event(&orch.db.local, &event).await {
        tracing::warn!(%error, "could not record a preview event");
    } else {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({
                "table": "previews", "projectId": record.project_id,
            }),
        );
    }
}

/// Rewrite a preview's row through `change`, when it is still the preview
/// `id` names.
async fn transition(
    orch: &Orchestrator,
    id: &str,
    change: impl FnOnce(&mut PreviewRecord),
) -> Option<PreviewRecord> {
    let mut record = store::load_by_id(&orch.db.local, id).await.ok().flatten()?;
    change(&mut record);
    if let Err(error) = store::save(&orch.db.local, &record).await {
        tracing::warn!(%error, "could not record a preview transition");
    }
    Some(record)
}

// ---------------------------------------------------------------------------
// Hooks.
// ---------------------------------------------------------------------------

/// Stop the previews of a resolving issue: those it started, and those of the
/// branches it owns.
pub(crate) async fn stop_issue_previews(
    orch: &Orchestrator,
    issue_id: &str,
    branches: &[(String, String)],
) -> Result<(), String> {
    if is_preview_runner() {
        return Ok(());
    }
    let mut targets: BTreeSet<(String, String)> = branches.iter().cloned().collect();
    for record in store::list_unstopped(&orch.db.local).await? {
        if record.issue_id.as_deref() == Some(issue_id) {
            targets.insert((record.project_id, record.branch));
        }
    }
    let mut failures = Vec::new();
    for (project_id, branch) in targets {
        if let Err(error) = stop(orch, &project_id, &branch, "issue resolved").await {
            failures.push(format!("{branch}: {error}"));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "preview teardown was not verified: {}",
            failures.join("; ")
        ))
    }
}

/// A branch landed: its preview stops. Detached, so a landing never waits on
/// a teardown.
pub(crate) fn note_branch_merged(orch: &Orchestrator, project_id: &str, branch: &str) {
    if is_preview_runner() {
        return;
    }
    let (orch, project_id, branch) = (orch.clone(), project_id.to_string(), branch.to_string());
    cairn_common::task::spawn(async move {
        if let Err(error) = stop(&orch, &project_id, &branch, "branch merged").await {
            tracing::warn!(%branch, %error, "could not stop a merged branch's preview");
        }
    });
}

/// A branch's head moved: its live preview follows ([`follow_branch_head`]),
/// detached so the commit that moved it never waits on Vite.
pub(crate) fn note_branch_head(orch: &Orchestrator, project_id: &str, branch: &str, new_tip: &str) {
    if is_preview_runner() {
        return;
    }
    let (orch, project_id, branch, new_tip) = (
        orch.clone(),
        project_id.to_string(),
        branch.to_string(),
        new_tip.to_string(),
    );
    cairn_common::task::spawn(async move {
        follow_branch_head(&orch, &project_id, &branch, &new_tip).await;
    });
}

/// A branch's head moved: a live preview follows it. A UI-only preview's
/// checkout is refreshed and its Vite restarted over the new commit; a
/// preview whose runner choice changes, or that runs its own runner, starts
/// again from the new head.
async fn follow_branch_head(orch: &Orchestrator, project_id: &str, branch: &str, new_tip: &str) {
    if is_preview_runner() {
        return;
    }
    let Ok(Some(record)) = store::load(&orch.db.local, project_id, branch).await else {
        return;
    };
    if record.state != "ready" || record.commit_id.as_deref() == Some(new_tip) {
        return;
    }
    let (fence, spec) = {
        let live = SERVICE.live.lock().await;
        let Some(live) = live.get(&record.id) else {
            return;
        };
        (live.fence.clone(), live.vite_spec.clone())
    };
    let reselected = match resolve(orch, project_id, branch).await {
        Ok(resolved) => RunnerKind::of(&resolved.choice),
        Err(failure) => {
            tracing::warn!(project_id, branch, message = %failure.summary, "a preview could not re-resolve its branch");
            return;
        }
    };
    let (Some(fence), Some(spec)) = (fence, spec) else {
        return;
    };
    if reselected != RunnerKind::Shared || RunnerKind::parse(&record.runner_kind) != reselected {
        if let Err(error) = restart(orch, project_id, branch).await {
            tracing::warn!(project_id, branch, %error, "a preview could not restart over its new head");
        }
        return;
    }
    if let Err(diagnostic) = crate::fleet::residency::refresh(orch, &fence, new_tip).await {
        tracing::warn!(project_id, branch, %diagnostic, "a preview checkout could not follow its branch");
        return;
    }
    let _ = crate::fleet::residency::stop(orch, &fence, VITE_KEY).await;
    let mut spec = spec;
    set_env(
        &mut spec,
        LABEL_ENV,
        preview_label(
            issue_number(orch, record.issue_id.as_deref()).await,
            branch,
            new_tip,
        ),
    );
    let branch_name = branch.to_string();
    match start_process(
        orch,
        &fence,
        VITE_KEY,
        PreviewProcessRole::Vite,
        &branch_name,
        vite_reservation(),
        spec,
    )
    .await
    {
        Ok(_) => {
            transition(orch, &record.id, |record| {
                record.commit_id = Some(new_tip.to_string());
                record.failure_attribution = None;
                record.failure = None;
            })
            .await;
            super::capture::spawn_capture(orch, &record.id);
        }
        Err(diagnostic) => {
            tracing::warn!(project_id, branch, %diagnostic, "a preview's Vite did not restart over its new head");
        }
    }
}

/// The runner's startup sweep: no preview outlives the process that started
/// it, so every row not stopped is marked stopped, every `BranchPreview`
/// residency the executor still holds is released, and the homes, scratch and
/// staged dependency directories under the previews root are deleted.
pub async fn sweep_startup(orch: &Orchestrator) -> Result<usize, String> {
    if is_preview_runner() {
        return Ok(0);
    }
    let records = store::list_unstopped(&orch.db.local).await?;
    let stopped = records.len();
    for mut record in records {
        record.state = "stopped".into();
        record.stopped_at = Some(now_ms());
        record.stop_reason = Some("runner restarted".into());
        store::save(&orch.db.local, &record).await?;
        record_event(
            orch,
            &record,
            EventKind::Stopped,
            PreviewSource::Resource,
            None,
            Some(serde_json::json!({ "reason": "runner restarted" })),
        )
        .await;
    }
    let mut failures = Vec::new();
    for cell in orch.fleet.snapshot().cells {
        let Some(residency) = cell.residency else {
            continue;
        };
        if !matches!(residency.holder, ResidencyHolder::BranchPreview { .. }) {
            continue;
        }
        let fence = ResidencyFence {
            holder: residency.holder.clone(),
            incarnation_id: residency.incarnation_id,
            cell_epoch: cell.cell_epoch,
        };
        if let Err(diagnostic) = crate::fleet::residency::release(orch, &fence).await {
            failures.push(format!("{}: {diagnostic}", residency.holder));
        }
    }
    if let Ok(root) = previews_root(orch) {
        for transient in ["homes", "tmp", "deps"] {
            let _ = std::fs::remove_dir_all(root.join(transient));
        }
    }
    if failures.is_empty() {
        Ok(stopped)
    } else {
        Err(format!(
            "preview residencies left by a previous runner were not released: {}",
            failures.join("; ")
        ))
    }
}

/// Stop every live preview nobody has touched for [`IDLE_AFTER`]. Returns how
/// many it stopped.
pub async fn sweep_idle(orch: &Orchestrator) -> usize {
    if is_preview_runner() {
        return 0;
    }
    let now = now_ms();
    let Ok(records) = store::list_unstopped(&orch.db.local).await else {
        return 0;
    };
    let mut stopped = 0;
    for record in records {
        if record.is_live() && is_idle(record.touched_at, now) {
            if let Err(error) = stop(orch, &record.project_id, &record.branch, "idle").await {
                tracing::warn!(branch = %record.branch, %error, "could not stop an idle preview");
            } else {
                stopped += 1;
            }
        }
    }
    stopped
}

/// The idle sweep, every [`IDLE_SWEEP_INTERVAL`] for the life of the runner.
pub fn spawn_idle_sweep(orch: Orchestrator) {
    if is_preview_runner() {
        return;
    }
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(IDLE_SWEEP_INTERVAL);
        loop {
            interval.tick().await;
            let stopped = sweep_idle(&orch).await;
            if stopped > 0 {
                tracing::info!(stopped, "stopped idle branch previews");
            }
        }
    });
}

// ---------------------------------------------------------------------------
// Launch.
// ---------------------------------------------------------------------------

/// The one placement gate for preview work: the colocated executor, and only
/// when it speaks the protocol preview work needs, the newest of which is a
/// preview process's own temp ([`PeerFeature::PreviewTemp`]). Returns its
/// executor id.
fn preview_peer(orch: &Orchestrator) -> Result<String, Failure> {
    match orch.fleet.colocated_executor_protocol() {
        None => Err(cairn_failure(
            "the colocated executor is not connected, and branch previews run only there",
        )),
        Some((id, protocol)) if protocol.supports(PeerFeature::PreviewTemp) => Ok(id),
        Some(_) => Err(cairn_failure(
            "the colocated executor speaks an older protocol than branch previews need; it updates with the runner",
        )),
    }
}

fn previews_root(orch: &Orchestrator) -> Result<PathBuf, Failure> {
    let declared = crate::config::settings::load_fleet(&orch.config_dir).colocated_build_root;
    previews_root_for(
        declared
            .as_ref()
            .map(|declaration| declaration.path.as_path()),
        &orch.config_dir,
        cairn_common::paths::os_home_dir().as_deref(),
    )
    .map_err(cairn_failure)
}

/// The previews root, or why there is none.
pub(crate) fn previews_root_of(orch: &Orchestrator) -> Result<PathBuf, String> {
    previews_root(orch).map_err(|failure| failure.summary)
}

/// What a launch with no seed says about where one will come from.
fn no_seed_failure(orch: &Orchestrator, seeds: &Path) -> Failure {
    let source = match orch.seed_refresh.status() {
        Some(status) => {
            let state = match (&status.postponed, &status.last_attempt) {
                (Some(reason), _) => format!("postponed: {reason}"),
                (None, Some(attempt)) => format!("last attempt: {}", attempt.detail),
                (None, None) => "not yet checked".to_string(),
            };
            format!(
                "the runner owes a refresh and makes one when the host's load and free space allow ({state}; checked every {} min)",
                status.check_every_secs.max(60) / 60
            )
        }
        None => format!(
            "this runner is not the installed service that refreshes it; the operator can make one with the census window: {SEED_COMMAND}"
        ),
    };
    cairn_failure(format!(
        "no sanitized seed exists under {}; {source}",
        seeds.display()
    ))
}

struct Resolved {
    repo: PathBuf,
    head: String,
    main_head: String,
    choice: RunnerChoice,
}

async fn project_repo(orch: &Orchestrator, project_id: &str) -> Result<(PathBuf, String), Failure> {
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT repo_path, default_branch FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| cairn_failure(format!("reading project {project_id}: {error}")))?
        .ok_or_else(|| cairn_failure(format!("no project {project_id}")))?;
    let repo = row
        .0
        .filter(|path| !path.is_empty())
        .ok_or_else(|| cairn_failure(format!("project {project_id} has no local repository")))?;
    Ok((
        PathBuf::from(repo),
        row.1.unwrap_or_else(|| "main".to_string()),
    ))
}

/// The paths `branch` changed since its merge-base with `main`, with the
/// range they were read from.
pub(crate) async fn branch_changes(
    orch: &Orchestrator,
    repo: &Path,
    branch: &str,
    main: &str,
) -> Result<(cairn_core_base::diff::BranchRange, Vec<String>), String> {
    let range = cairn_core_base::diff::live_branch_range(
        &orch.jj_binary_path,
        &orch.config_dir,
        repo,
        branch,
        main,
    )
    .await?;
    let store = cairn_core_base::storage::ObjectStore::new(repo, None)
        .map_err(|error| format!("opening the object store: {error}"))?;
    let changed = cairn_core_base::storage::range_changed_paths(&store, &range.base, &range.tip)?;
    Ok((range, changed))
}

async fn resolve(orch: &Orchestrator, project_id: &str, branch: &str) -> Result<Resolved, Failure> {
    let (repo, main) = project_repo(orch, project_id).await?;
    let (range, changed) = branch_changes(orch, &repo, branch, &main)
        .await
        .map_err(|error| cairn_failure(format!("reading what {branch} changed: {error}")))?;
    let choice = select::select_runner(changed.iter().map(String::as_str));
    Ok(Resolved {
        repo,
        head: range.tip,
        main_head: range.target_head,
        choice,
    })
}

async fn run_launch(orch: &Orchestrator, id: &str) {
    let result = launch(orch, id).await;
    let (failure, source, actor) = {
        let live = SERVICE.live.lock().await;
        let Some(preview) = live.get(id) else {
            // Stopped while starting: the stop owns the teardown.
            return;
        };
        (result.err(), preview.source, preview.actor.clone())
    };
    match failure {
        None => {
            let timings = SERVICE
                .live
                .lock()
                .await
                .get(id)
                .map(|preview| preview.timings.clone())
                .unwrap_or_default();
            if let Some(record) = transition(orch, id, |record| {
                record.state = "ready".into();
                record.ready_at = Some(now_ms());
            })
            .await
            {
                record_event(
                    orch,
                    &record,
                    EventKind::Ready,
                    source,
                    actor,
                    Some(serde_json::json!({
                        "runnerKind": record.runner_kind,
                        "timings": timings,
                    })),
                )
                .await;
                super::capture::spawn_capture(orch, id);
            }
        }
        Some(mut failure) => {
            let live = SERVICE.live.lock().await.remove(id);
            if let Some(live) = live {
                if failure.sections.is_empty() {
                    let log = live.log.lock().unwrap();
                    let tail = log
                        .iter()
                        .rev()
                        .take(40)
                        .rev()
                        .map(String::as_str)
                        .collect::<Vec<_>>()
                        .join("\n");
                    failure.add_section("preview log", &tail);
                }
                let problems = teardown(orch, live).await;
                failure.add_section("teardown", &problems.join("\n"));
            }
            let Failure {
                attribution,
                summary,
                sections,
            } = failure;
            let failure = PreviewFailure { summary, sections };
            if let Some(record) = transition(orch, id, |record| {
                record.state = "failed".into();
                record.failure_attribution = Some(attribution.as_str().into());
                record.failure = Some(failure.clone());
                record.stopped_at = Some(now_ms());
            })
            .await
            {
                let kind = match attribution {
                    Attribution::Branch => EventKind::FailedBranch,
                    Attribution::Cairn => EventKind::CairnUnavailable,
                };
                record_event(
                    orch,
                    &record,
                    kind,
                    source,
                    actor,
                    Some(serde_json::json!({
                        "runnerKind": record.runner_kind,
                        "message": failure.summary,
                    })),
                )
                .await;
            }
            return;
        }
    }
    if let Some(live) = SERVICE.live.lock().await.get(id) {
        let _ = live.settled.send(true);
    }
}

async fn launch(orch: &Orchestrator, id: &str) -> Result<(), Failure> {
    let record = store::load_by_id(&orch.db.local, id)
        .await
        .map_err(cairn_failure)?
        .ok_or_else(|| cairn_failure("the preview's row disappeared"))?;
    let project_id = record.project_id.clone();
    let branch = record.branch.clone();
    let resolved = resolve(orch, &project_id, &branch).await?;
    let kind = RunnerKind::of(&resolved.choice);
    transition(orch, id, |record| {
        record.runner_kind = kind.as_str().into();
        record.commit_id = Some(resolved.head.clone());
    })
    .await;
    let executor_id = preview_peer(orch)?;
    let root = previews_root(orch)?;
    let (seed_dir, seed) =
        newest_seed(&root).ok_or_else(|| no_seed_failure(orch, &root.join("seeds")))?;
    transition(orch, id, |record| {
        record.seed_built_at = Some(seed.built_at_unix_ms);
    })
    .await;
    update_live(id, |live| live.kind = Some(kind)).await;

    let candidates: Vec<CapCandidate> = {
        let live = SERVICE.live.lock().await;
        let ids: Vec<String> = live
            .values()
            .filter(|preview| preview.id != id && preview.kind.is_some())
            .map(|preview| preview.id.clone())
            .collect();
        drop(live);
        let mut candidates = Vec::new();
        for other in ids {
            if let Ok(Some(row)) = store::load_by_id(&orch.db.local, &other).await {
                if row.is_live() {
                    candidates.push(CapCandidate {
                        id: row.id,
                        kind: RunnerKind::parse(&row.runner_kind),
                        touched_at: row.touched_at,
                    });
                }
            }
        }
        candidates
    };
    if let Some(victim) = eviction_victim(&candidates, kind) {
        if let Ok(Some(row)) = store::load_by_id(&orch.db.local, &victim).await {
            let _ = stop(
                orch,
                &row.project_id,
                &row.branch,
                "evicted: least recently used",
            )
            .await;
        }
    }

    let (fence, checkout) = acquire_residency(
        orch,
        holder_for(id),
        &project_id,
        &branch,
        &resolved.repo,
        &resolved.head,
        ResidencyFootprint {
            memory_bytes: 0,
            disk_growth_bytes: CHECKOUT_DISK_BYTES,
        },
    )
    .await?;
    let (log, exits) = {
        let live = SERVICE.live.lock().await;
        let live = live
            .get(id)
            .ok_or_else(|| cairn_failure("stopped while starting"))?;
        (live.log.clone(), live.exits.clone())
    };
    let subscription = watch_processes(orch, &fence, log.clone(), exits.clone());
    let keepalive = spawn_keepalive(orch, fence.clone(), log.clone());
    update_live(id, |live| {
        live.fence = Some(fence.clone());
        live.events = Some(subscription);
        live.keepalive = Some(keepalive);
    })
    .await;
    let cell = checked_out_cell(
        &checkout.path,
        reported_checkout(&checkout, &fence),
        orch.fleet
            .residency_route_executor(&fence.holder)
            .as_deref(),
        &executor_id,
        &resolved.head,
    )?;

    let taken = taken_ports().await;
    let vite_port = allocate_port(
        &format!("preview:{project_id}:{branch}:vite"),
        &taken,
        port_answers,
    )
    .ok_or_else(|| cairn_failure("no free preview port"))?;
    let origin = format!("http://localhost:{vite_port}");
    update_live(id, |live| {
        live.vite_port = Some(vite_port);
        live.origin = Some(origin.clone());
    })
    .await;

    // Every confined process of this preview uses it as `$TMPDIR`.
    let tmp = root.join("tmp").join(id);
    std::fs::create_dir_all(&tmp)
        .map_err(|error| cairn_failure(format!("creating {}: {error}", tmp.display())))?;
    let install_started = Instant::now();
    install_dependencies(
        orch,
        &executor_id,
        &project_id,
        &resolved,
        &fence,
        &cell,
        &root,
        &tmp,
        id,
    )
    .await?;
    let install_ms = install_started.elapsed().as_millis() as u64;
    update_live(id, |live| live.timings.install_ms = Some(install_ms)).await;

    let runner_started = Instant::now();
    let (runner_port, token, runner_commit) = match kind {
        RunnerKind::Shared => {
            let shared = shared_runner(
                orch,
                &SharedContext {
                    executor_id: &executor_id,
                    project_id: &project_id,
                    repo: &resolved.repo,
                    main_head: &resolved.main_head,
                    root: &root,
                    seed_dir: &seed_dir,
                },
                Some(origin.clone()),
                id,
            )
            .await?;
            (shared.0, shared.1, shared.2)
        }
        RunnerKind::Branch => {
            let (port, token) = branch_runner(
                orch,
                &executor_id,
                &project_id,
                &branch,
                &resolved,
                &fence,
                &root,
                &seed_dir,
                &tmp,
                &origin,
                id,
            )
            .await?;
            (port, token, resolved.head.clone())
        }
    };
    update_live(id, |live| live.runner_port = Some(runner_port)).await;
    let backend_key = backend_key_at(&resolved.repo, &runner_commit).ok();
    transition(orch, id, |record| {
        record.state = "starting".into();
        record.runner_commit = Some(runner_commit.clone());
        record.backend_key = backend_key.clone();
        record.vite_port = Some(vite_port);
        record.runner_port = Some(runner_port);
    })
    .await;

    let label = preview_label(
        issue_number(orch, record.issue_id.as_deref()).await,
        &branch,
        &resolved.head,
    );
    let spec = vite_spec(
        vite_port,
        runner_port,
        &token,
        &label,
        seed.built_at_unix_ms,
        &tmp,
    );
    update_live(id, |live| live.vite_spec = Some(spec.clone())).await;
    let vite_started = Instant::now();
    start_process(
        orch,
        &fence,
        VITE_KEY,
        PreviewProcessRole::Vite,
        &branch,
        vite_reservation(),
        spec,
    )
    .await?;
    let runner_attribution = match kind {
        RunnerKind::Shared => Attribution::Cairn,
        RunnerKind::Branch => Attribution::Branch,
    };
    wait_for(runner_port, &exits, RUNNER_KEY, runner_attribution).await?;
    let runner_ready_ms = runner_started.elapsed().as_millis() as u64;
    wait_for(vite_port, &exits, VITE_KEY, Attribution::Branch).await?;
    warm_dependency_optimizer(vite_port).await;
    let vite_ready_ms = vite_started.elapsed().as_millis() as u64;
    update_live(id, |live| {
        live.timings.vite_ready_ms = Some(vite_ready_ms);
        live.timings.runner_ready_ms = Some(runner_ready_ms);
    })
    .await;
    transition(orch, id, |record| {
        record.url = Some(origin.clone());
    })
    .await;
    Ok(())
}

fn backend_key_at(repo: &Path, commit: &str) -> Result<String, String> {
    let store = cairn_core_base::storage::ObjectStore::new(repo, None)
        .map_err(|error| format!("opening the object store: {error}"))?;
    select::backend_tree_key(&store, commit)
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

/// The commit the executor reports the fenced residency's checkout at, from
/// its own reply; `None` when the reply is another residency's cell.
fn reported_checkout<'a>(cell: &'a PersistentCellState, fence: &ResidencyFence) -> Option<&'a str> {
    cell.residency
        .as_ref()
        .filter(|residency| {
            residency.holder == fence.holder && residency.incarnation_id == fence.incarnation_id
        })
        .map(|residency| residency.current_base_commit.as_str())
}

/// The preview's checkout directory, once it may be read. This process reads
/// it from its own filesystem, so the cell must be held by the colocated
/// executor, and it holds the branch's tree only once that executor has
/// reported the checkout at `commit`. Short of either, reading it would judge
/// the branch by a directory Cairn has not finished preparing, so the failure
/// is Cairn's: nothing in a branch decides where its cell lands or when its
/// checkout completes.
fn checked_out_cell(
    path: &str,
    reported: Option<&str>,
    held_by: Option<&str>,
    colocated: &str,
    commit: &str,
) -> Result<PathBuf, Failure> {
    if held_by != Some(colocated) {
        return Err(cairn_failure(format!(
            "the preview's cell is held by {}, not this machine's executor, so its checkout cannot be read here",
            held_by.unwrap_or("no executor")
        )));
    }
    match reported {
        Some(reported) if reported == commit => Ok(PathBuf::from(path)),
        Some(reported) => Err(cairn_failure(format!(
            "the executor reports the preview's checkout at {}, not the branch head {}",
            short(reported),
            short(commit)
        ))),
        None => Err(cairn_failure(
            "the executor answered the preview's checkout with another residency's cell",
        )),
    }
}

/// Acquire a preview residency and move its checkout to `commit`, returning
/// the cell as the executor reported it once the checkout was done.
async fn acquire_residency(
    orch: &Orchestrator,
    holder: ResidencyHolder,
    project_id: &str,
    branch: &str,
    repo: &Path,
    commit: &str,
    footprint: ResidencyFootprint,
) -> Result<(ResidencyFence, PersistentCellState), Failure> {
    let request = ResidencyAcquireRequest {
        holder,
        repository: RepositoryLocator::ColocatedPath {
            project_id: project_id.to_string(),
            repository_id: project_id.to_string(),
            absolute_path: repo.to_string_lossy().into_owned(),
        },
        executor: None,
        owner_ref: None,
        selector: Some(branch.to_string()),
        initial_base_commit: commit.to_string(),
        footprint,
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: LEASE_TIMEOUT_MS,
            reclaim_grace_ms: RECLAIM_GRACE_MS,
        },
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: crate::fleet::default_wait_horizon_unix_ms(
            &crate::config::settings::load_fleet(&orch.config_dir),
        ),
        waiting_since_unix_ms: now_ms(),
    };
    let fence = crate::fleet::residency::acquire(orch, request)
        .await
        .map_err(|refusal| {
            cairn_failure(format!(
                "no place for the preview on this machine: {}",
                refusal.diagnostic
            ))
        })?;
    match crate::fleet::residency::refreshed_cell(orch, &fence, commit).await {
        Ok(cell) => Ok((fence, cell)),
        Err(diagnostic) => {
            let _ = crate::fleet::residency::release(orch, &fence).await;
            Err(cairn_failure(format!(
                "checking out {branch} for its preview: {diagnostic}"
            )))
        }
    }
}

async fn start_process(
    orch: &Orchestrator,
    fence: &ResidencyFence,
    key: &str,
    role: PreviewProcessRole,
    branch: &str,
    reservation: ResourceReservation,
    spec: ResidentProcessSpec,
) -> Result<u64, Failure> {
    let result = orch
        .fleet
        .operate_residency(
            orch,
            ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: key.to_string(),
                kind: ResidentProcessKind::BranchPreview {
                    branch: branch.to_string(),
                    role,
                },
                reservation: Some(reservation),
                process: Box::new(spec),
            },
        )
        .await;
    started_process_generation(result, key)
}

fn started_process_generation(result: ResidencyResult, key: &str) -> Result<u64, Failure> {
    match result {
        ResidencyResult::State { ref cell } => cell
            .occupancy
            .processes
            .get(key)
            .map(|process| process.generation)
            .ok_or_else(|| cairn_failure(format!("the executor started no {key} process"))),
        other => Err(
            match crate::fleet::residency::acquisition_refusal_text(&other) {
                Some(diagnostic) => cairn_failure(diagnostic),
                None => {
                    let mut failure = cairn_failure(
                        "The executor did not confirm that the preview process started.",
                    );
                    failure.add_section("executor diagnostic", &format!("{other:?}"));
                    failure
                }
            },
        ),
    }
}

/// Vite is charged no concurrency (`charged_concurrency_units` honours a
/// declared zero for no other working kind); its memory is.
fn vite_reservation() -> ResourceReservation {
    ResourceReservation {
        stated: None,
        memory_bytes: VITE_MEMORY_BYTES,
        disk_growth_bytes: 0,
        concurrency_units: 0,
        source: ResourceReservationSource::Declared,
        measured_peak_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

fn runner_reservation() -> ResourceReservation {
    ResourceReservation {
        stated: None,
        memory_bytes: RUNNER_MEMORY_BYTES,
        disk_growth_bytes: 0,
        concurrency_units: 1,
        source: ResourceReservationSource::Declared,
        measured_peak_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

/// The Vite env var the in-preview banner reads its `#N · sha` from.
const LABEL_ENV: &str = "VITE_CAIRN_PREVIEW_LABEL";

/// What the in-preview banner names: `#N · sha`, or the branch in place of
/// `#N` when the preview belongs to no issue.
pub(crate) fn preview_label(issue_number: Option<i64>, branch: &str, head: &str) -> String {
    let sha: String = head.chars().take(7).collect();
    match issue_number {
        Some(number) => format!("#{number} · {sha}"),
        None => format!("{branch} · {sha}"),
    }
}

async fn issue_number(orch: &Orchestrator, issue_id: Option<&str>) -> Option<i64> {
    orch.db
        .local
        .query_opt(
            "SELECT number FROM issues WHERE id = ?1",
            (issue_id?.to_string(),),
            |row| row.i64(0),
        )
        .await
        .ok()
        .flatten()
}

/// Replace one env var of a stored spec, so a restarted Vite names its new head.
fn set_env(spec: &mut ResidentProcessSpec, key: &str, value: String) {
    spec.env.retain(|(name, _)| name != key);
    spec.env.push((key.to_string(), value));
}

fn preview_spec(
    program: String,
    args: Vec<String>,
    env: Vec<(String, String)>,
    sandbox: PreviewSandbox,
) -> ResidentProcessSpec {
    ResidentProcessSpec {
        program,
        args,
        launch_command: None,
        cwd: String::new(),
        cwd_root: ResidentProcessCwdRoot::Checkout,
        env,
        sandbox_mode: ProcessSandboxMode::Preview,
        sandbox_policy: None,
        preview: Some(sandbox),
        runtime_assets: Vec::new(),
        runtime_packages: Vec::new(),
        io: ResidentProcessIoMode::Pipe,
        stdout_framing: ResidentStreamFraming::Bytes,
        node_scratch: None,
        relay: None,
    }
}

/// The branch's Vite in browser mode, pointed at its runner
/// (`docs/dev-instances.md`, "Browser mode").
fn vite_spec(
    vite_port: u16,
    runner_port: u16,
    token: &str,
    label: &str,
    seeded_at: u64,
    tmp: &Path,
) -> ResidentProcessSpec {
    let seeded_at = chrono::DateTime::from_timestamp_millis(seeded_at as i64)
        .map(|at| at.to_rfc3339())
        .unwrap_or_default();
    preview_spec(
        "bun".into(),
        vec![
            "node_modules/vite/bin/vite.js".into(),
            "--port".into(),
            vite_port.to_string(),
            "--strictPort".into(),
        ],
        vec![
            ("CAIRN_VITE_PORT".into(), vite_port.to_string()),
            (
                "VITE_CAIRN_PREVIEW_RUNNER_URL".into(),
                format!("http://127.0.0.1:{runner_port}"),
            ),
            ("VITE_CAIRN_PREVIEW_TOKEN".into(), token.to_string()),
            (LABEL_ENV.into(), label.to_string()),
            ("VITE_CAIRN_PREVIEW_SEEDED_AT".into(), seeded_at),
            ("BROWSER".into(), "none".into()),
        ],
        PreviewSandbox {
            writable: Vec::new(),
            readable: Vec::new(),
            ports: vec![vite_port, runner_port],
            temp: Some(tmp.to_string_lossy().into_owned()),
        },
    )
}

/// `cairn-orch --preview` over `home`, admitting exactly `origins`.
fn runner_spec(
    binary: &Path,
    home: &Path,
    port: u16,
    origins: &BTreeSet<String>,
    tmp: &Path,
) -> ResidentProcessSpec {
    let mut args = vec![
        "--preview".into(),
        "--port".into(),
        port.to_string(),
        "--data-dir".into(),
        home.to_string_lossy().into_owned(),
    ];
    for origin in origins {
        args.push("--allowed-origin".into());
        args.push(origin.clone());
    }
    let target = binary
        .parent()
        .and_then(Path::parent)
        .unwrap_or(binary)
        .to_string_lossy()
        .into_owned();
    preview_spec(
        binary.to_string_lossy().into_owned(),
        args,
        vec![("CAIRN_HOME".into(), home.to_string_lossy().into_owned())],
        PreviewSandbox {
            writable: vec![home.to_string_lossy().into_owned()],
            readable: vec![target],
            ports: vec![port],
            temp: Some(tmp.to_string_lossy().into_owned()),
        },
    )
}

/// A runner home: a copy-on-write clone of the seed (its database, without
/// the manifest) with a freshly minted `mcp_auth_secret` and nothing else.
/// Returns the home and the base64 token of its secret.
fn prepare_home(root: &Path, name: &str, seed_dir: &Path) -> Result<(PathBuf, String), String> {
    let homes = root.join("homes");
    std::fs::create_dir_all(&homes)
        .map_err(|error| format!("creating {}: {error}", homes.display()))?;
    let home = homes.join(name);
    if home.exists() {
        std::fs::remove_dir_all(&home)
            .map_err(|error| format!("clearing {}: {error}", home.display()))?;
    }
    cow::clone_tree(
        seed_dir,
        &home,
        &CloneOptions {
            exclude: vec![PathBuf::from(SEED_MANIFEST)],
            deadline: None,
        },
    )
    .map_err(|error| format!("cloning the seed into {}: {error}", home.display()))?;
    if !home.join(cairn_common::paths::RUNNER_DB_FILENAME).is_file() {
        return Err(format!(
            "the seed at {} has no database",
            seed_dir.display()
        ));
    }
    let token = crate::callback::auth::McpAuthState::new(home.clone())
        .get_secret_for_mcp()
        .map_err(|error| format!("minting the preview's secret: {error}"))?;
    Ok((home, token))
}

struct SharedContext<'a> {
    executor_id: &'a str,
    project_id: &'a str,
    repo: &'a Path,
    main_head: &'a str,
    root: &'a Path,
    seed_dir: &'a Path,
}

/// The project's shared runner, started, rebuilt or restarted as needed so it
/// runs main's current binary over the newest seed and admits exactly the
/// live UI-only origins plus `joining`. Returns its port, token and commit.
async fn shared_runner(
    orch: &Orchestrator,
    context: &SharedContext<'_>,
    joining: Option<String>,
    joining_id: &str,
) -> Result<(u16, String, String), Failure> {
    let backend_key = backend_key_at(context.repo, context.main_head).map_err(cairn_failure)?;
    let target = build::main_target(context.root, &backend_key)
        .map_err(|error| cairn_failure(error.to_string()))?;
    let binary = build::runner_binary(&target);
    let mut origins = live_shared_origins(Some(joining_id)).await;
    origins.extend(joining);

    let mut shared = match SERVICE.shared.try_lock() {
        Ok(shared) => shared,
        Err(_) => {
            log_line(
                joining_id,
                "[cairn] waiting for the shared runner to finish starting for another preview"
                    .into(),
            )
            .await;
            SERVICE.shared.lock().await
        }
    };
    let fresh = shared.get(context.project_id).is_some_and(|runner| {
        runner.backend_key == backend_key && runner.seed_dir == context.seed_dir
    });
    if fresh {
        let runner = shared.get_mut(context.project_id).expect("checked");
        if runner.origins != origins {
            restart_shared_process(orch, runner, origins).await?;
        }
        return Ok((runner.port, runner.token.clone(), runner.commit.clone()));
    }
    if let Some(stale) = shared.remove(context.project_id) {
        stop_shared(orch, stale).await;
    }

    let holder_id = shared_holder_id(context.project_id);
    let tmp = context.root.join("tmp").join(&holder_id);
    std::fs::create_dir_all(&tmp)
        .map_err(|error| cairn_failure(format!("creating {}: {error}", tmp.display())))?;
    if !binary.is_file() {
        let built = build_runner(
            orch,
            BuildContext {
                log_to: joining_id,
                executor_id: context.executor_id,
                project_id: context.project_id,
                repo: context.repo,
                commit: context.main_head,
                bound: None,
                target: &target,
                root: context.root,
                tmp: &tmp,
                branch_build: false,
            },
        )
        .await?;
        update_live(joining_id, |live| {
            live.timings.build_ms = Some(built.ms);
            live.timings.build_width = built.width;
        })
        .await;
    }
    let _ = build::touch_target(&target);

    let (fence, checkout) = acquire_residency(
        orch,
        holder_for(&holder_id),
        context.project_id,
        "main",
        context.repo,
        context.main_head,
        ResidencyFootprint {
            memory_bytes: 0,
            disk_growth_bytes: CHECKOUT_DISK_BYTES,
        },
    )
    .await?;
    let started = async {
        // The runner answers on this machine's loopback, so its cell must be here.
        checked_out_cell(
            &checkout.path,
            reported_checkout(&checkout, &fence),
            orch.fleet
                .residency_route_executor(&fence.holder)
                .as_deref(),
            context.executor_id,
            context.main_head,
        )?;
        let (home, token) =
            prepare_home(context.root, &holder_id, context.seed_dir).map_err(cairn_failure)?;
        let mut taken = taken_ports().await;
        taken.extend(shared.values().map(|runner| runner.port));
        let port = allocate_port(
            &format!("preview:{}:shared-runner", context.project_id),
            &taken,
            port_answers,
        )
        .ok_or_else(|| cairn_failure("no free preview port"))?;
        let log: LogTail = Arc::new(StdMutex::new(VecDeque::new()));
        let exits: Exits = Arc::new(StdMutex::new(Vec::new()));
        let events = watch_processes(orch, &fence, log.clone(), exits.clone());
        start_process(
            orch,
            &fence,
            RUNNER_KEY,
            PreviewProcessRole::Runner,
            "main",
            runner_reservation(),
            runner_spec(&binary, &home, port, &origins, &tmp),
        )
        .await
        .map_err(|diagnostic| cairn_failure(format!("starting the shared runner: {diagnostic}")))?;
        wait_for(port, &exits, RUNNER_KEY, Attribution::Cairn).await?;
        Ok::<_, Failure>(SharedRunner {
            keepalive: spawn_keepalive(orch, fence.clone(), log.clone()),
            fence: fence.clone(),
            port,
            home,
            token,
            binary: binary.clone(),
            backend_key: backend_key.clone(),
            commit: context.main_head.to_string(),
            seed_dir: context.seed_dir.to_path_buf(),
            origins: origins.clone(),
            log,
            _events: events,
        })
    }
    .await;
    match started {
        Ok(runner) => {
            let answer = (runner.port, runner.token.clone(), runner.commit.clone());
            shared.insert(context.project_id.to_string(), runner);
            Ok(answer)
        }
        Err(failure) => {
            crate::fleet::residency::rollback(orch, &fence, RUNNER_KEY).await;
            let _ = std::fs::remove_dir_all(context.root.join("homes").join(&holder_id));
            Err(failure)
        }
    }
}

/// The origins of live UI-only previews, leaving out `except`.
async fn live_shared_origins(except: Option<&str>) -> BTreeSet<String> {
    let live: Vec<LiveOrigin> = SERVICE
        .live
        .lock()
        .await
        .values()
        .filter(|preview| Some(preview.id.as_str()) != except)
        .filter_map(|preview| {
            Some(LiveOrigin {
                kind: preview.kind?,
                origin: preview.origin.clone()?,
            })
        })
        .collect();
    allowlist(&AllowlistFor::Shared, &live)
}

/// `cairn-orch --preview` takes its origins only at start, so changing the
/// shared runner's allowlist restarts it over the same home.
async fn restart_shared_process(
    orch: &Orchestrator,
    runner: &mut SharedRunner,
    origins: BTreeSet<String>,
) -> Result<(), Failure> {
    crate::fleet::residency::stop(orch, &runner.fence, RUNNER_KEY)
        .await
        .map_err(|diagnostic| cairn_failure(format!("stopping the shared runner: {diagnostic}")))?;
    wait_port_free(runner.port).await;
    let tmp = sibling_tmp(&runner.home);
    let _ = std::fs::create_dir_all(&tmp);
    let exits: Exits = Arc::new(StdMutex::new(Vec::new()));
    let _events = watch_processes(orch, &runner.fence, runner.log.clone(), exits.clone());
    start_process(
        orch,
        &runner.fence,
        RUNNER_KEY,
        PreviewProcessRole::Runner,
        "main",
        runner_reservation(),
        runner_spec(&runner.binary, &runner.home, runner.port, &origins, &tmp),
    )
    .await
    .map_err(|diagnostic| cairn_failure(format!("restarting the shared runner: {diagnostic}")))?;
    wait_for(runner.port, &exits, RUNNER_KEY, Attribution::Cairn).await?;
    runner.origins = origins;
    Ok(())
}

/// A home's scratch: `<root>/homes/<name>` keeps its temp at `<root>/tmp/<name>`.
fn sibling_tmp(home: &Path) -> PathBuf {
    let name = home
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    home.parent()
        .and_then(Path::parent)
        .map(|root| root.join("tmp").join(&name))
        .unwrap_or_else(|| std::env::temp_dir().join(name))
}

async fn stop_shared(orch: &Orchestrator, runner: SharedRunner) {
    runner.keepalive.abort();
    let _ = crate::fleet::residency::stop(orch, &runner.fence, RUNNER_KEY).await;
    if let Err(diagnostic) = crate::fleet::residency::release(orch, &runner.fence).await {
        tracing::warn!(%diagnostic, "the shared preview runner's residency was not released");
    }
    if !wait_port_free(runner.port).await {
        tracing::warn!(
            port = runner.port,
            "the shared preview runner's port is still answering"
        );
    }
    let _ = std::fs::remove_dir_all(sibling_tmp(&runner.home));
    let _ = std::fs::remove_dir_all(&runner.home);
}

/// After a UI-only preview leaves: the shared runner drops its origin, or
/// stops with the last.
async fn reconcile_shared(orch: &Orchestrator, project_id: &str) {
    let origins = live_shared_origins(None).await;
    let mut shared = SERVICE.shared.lock().await;
    if origins.is_empty() {
        if let Some(runner) = shared.remove(project_id) {
            stop_shared(orch, runner).await;
        }
        return;
    }
    if let Some(runner) = shared.get_mut(project_id) {
        if runner.origins != origins {
            if let Err(failure) = restart_shared_process(orch, runner, origins).await {
                tracing::warn!(message = %failure.summary, "the shared preview runner did not restart");
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn branch_runner(
    orch: &Orchestrator,
    executor_id: &str,
    project_id: &str,
    branch: &str,
    resolved: &Resolved,
    fence: &ResidencyFence,
    root: &Path,
    seed_dir: &Path,
    tmp: &Path,
    origin: &str,
    id: &str,
) -> Result<(u16, String), Failure> {
    let target = build::branch_target(root, branch);
    if let Ok(main_key) = backend_key_at(&resolved.repo, &resolved.main_head) {
        if let Ok(main) = build::main_target(root, &main_key) {
            if let Err(error) = build::seed_branch_target(&main, &target) {
                tracing::info!(%error, "a branch preview target starts cold");
            }
        }
    }
    let built = build_runner(
        orch,
        BuildContext {
            log_to: id,
            executor_id,
            project_id,
            repo: &resolved.repo,
            commit: &resolved.head,
            bound: Some(fence),
            target: &target,
            root,
            tmp,
            branch_build: true,
        },
    )
    .await?;
    update_live(id, |live| {
        live.timings.build_ms = Some(built.ms);
        live.timings.build_width = built.width;
    })
    .await;
    let (home, token) = prepare_home(root, id, seed_dir).map_err(cairn_failure)?;
    update_live(id, |live| live.runner_home = Some(home.clone())).await;
    let taken = taken_ports().await;
    let port = allocate_port(
        &format!("preview:{project_id}:{branch}:runner"),
        &taken,
        port_answers,
    )
    .ok_or_else(|| cairn_failure("no free preview port"))?;
    update_live(id, |live| live.runner_port = Some(port)).await;
    let origins = allowlist(
        &AllowlistFor::Branch {
            origin: origin.to_string(),
        },
        &[],
    );
    start_process(
        orch,
        fence,
        RUNNER_KEY,
        PreviewProcessRole::Runner,
        branch,
        runner_reservation(),
        runner_spec(&build::runner_binary(&target), &home, port, &origins, tmp),
    )
    .await?;
    Ok((port, token))
}

struct BuildContext<'a> {
    log_to: &'a str,
    executor_id: &'a str,
    project_id: &'a str,
    repo: &'a Path,
    commit: &'a str,
    /// The preview's own cell, for a branch's build: its code is the branch's,
    /// so it builds where the branch is checked out, under preview confinement.
    bound: Option<&'a ResidencyFence>,
    target: &'a Path,
    root: &'a Path,
    /// The confined build's `$TMPDIR`: the preview's own, or the shared
    /// runner's.
    tmp: &'a Path,
    branch_build: bool,
}

struct Built {
    ms: u64,
    width: Option<u32>,
}

/// One batch of the runner build, before it is bound to a commit and cell.
struct BuildStep {
    header: &'static str,
    script: String,
    env: Vec<(String, String)>,
    sandbox_mode: ProcessSandboxMode,
    preview: Option<PreviewSandbox>,
    timeout_ms: u64,
}

impl BuildContext<'_> {
    fn batch(&self, step: BuildStep) -> BatchSpec<'_> {
        BatchSpec {
            log_to: self.log_to,
            executor_id: self.executor_id,
            project_id: self.project_id,
            repo: self.repo,
            commit: self.commit,
            bound: self.bound.cloned(),
            header: step.header,
            script: step.script,
            env: step.env,
            sandbox_mode: step.sandbox_mode,
            preview: step.preview,
            timeout_ms: step.timeout_ms,
        }
    }
}

/// The runner build's batches, in order (`docs/previews.md`, "Runner selection"):
/// fill the machine's Cargo registry from the checkout's `Cargo.lock` under
/// the ordinary batch policy, with network, then build confined with none.
///
/// The fetch runs no build script, and it runs from main's repository root
/// (`repo`) against the checkout's manifest: Cargo and rustup read
/// `.cargo/config.toml` and `rust-toolchain.toml` from the working directory,
/// so main's pinned toolchain and config apply and the branch's, which could
/// name a credential provider or a toolchain binary, are never read while the
/// network is open. Both steps use the executor's own `CARGO_HOME`, so the
/// registry the fetch fills is the one the confined build reads.
fn runner_build_steps(repo: &Path, target: &Path, tmp: &Path) -> [BuildStep; 2] {
    [
        BuildStep {
            header: "preview crate fetch",
            script: format!(
                "manifest=\"$PWD/src-tauri/Cargo.toml\" && cd {} && cargo fetch --locked --manifest-path \"$manifest\"",
                sh_quote(&repo.to_string_lossy())
            ),
            env: Vec::new(),
            sandbox_mode: ProcessSandboxMode::BranchCode,
            preview: None,
            timeout_ms: INSTALL_TIMEOUT_MS,
        },
        BuildStep {
            header: "preview runner build",
            script: "cargo build --manifest-path src-tauri/Cargo.toml -p cairn-orch".into(),
            env: vec![(
                "CARGO_TARGET_DIR".into(),
                target.to_string_lossy().into_owned(),
            )],
            sandbox_mode: ProcessSandboxMode::Preview,
            preview: Some(runner_build_sandbox(target, tmp)),
            timeout_ms: BUILD_TIMEOUT_MS,
        },
    ]
}

/// Whose fault a failed crate fetch is. The fetch runs no branch code, so its
/// failure is Cairn's (the network, the registry, the machine's toolchain),
/// except Cargo's own refusal to change a branch's `Cargo.lock` that disagrees
/// with its manifests. That one reading of output can only move a failure
/// onto the branch, never off it, and main's own lock is never the branch's.
fn crate_fetch_result(outcome: BatchOutcome, branch_build: bool) -> Result<(), Failure> {
    let lock_refused = matches!(
        &outcome,
        BatchOutcome::Failed { output, .. } if output.lines().rev().take(40).any(|line| {
            line.starts_with("error:") && line.contains("--locked was passed to prevent this")
        })
    );
    let attribution = if branch_build && lock_refused {
        Attribution::Branch
    } else {
        Attribution::Cairn
    };
    process_result(outcome, attribution, Phase::CrateFetch).map(|_| ())
}

/// `cargo build -p cairn-orch` into `target`, one preview build at a time,
/// holding the target's build lock throughout, then evicting old targets.
async fn build_runner(orch: &Orchestrator, context: BuildContext<'_>) -> Result<Built, Failure> {
    let _one_at_a_time = match SERVICE.build.try_lock() {
        Ok(build) => build,
        Err(_) => {
            log_line(
                context.log_to,
                "[cairn] waiting for another preview's runner build to finish".into(),
            )
            .await;
            SERVICE.build.lock().await
        }
    };
    let [fetch, compile] = runner_build_steps(context.repo, context.target, context.tmp);
    let fetched = run_batch(orch, context.batch(fetch)).await;
    crate_fetch_result(fetched, context.branch_build)?;
    std::fs::create_dir_all(context.target).map_err(|error| {
        cairn_failure(format!("creating {}: {error}", context.target.display()))
    })?;
    let lock = build::acquire_build_lock(context.target)
        .map_err(|error| cairn_failure(error.to_string()))?;
    let started = Instant::now();
    let outcome = run_batch(orch, context.batch(compile)).await;
    let ms = started.elapsed().as_millis() as u64;
    let _ = build::touch_target(context.target);
    drop(lock);
    let live_branches: HashSet<String> = SERVICE
        .live
        .lock()
        .await
        .values()
        .filter(|preview| preview.kind == Some(RunnerKind::Branch))
        .map(|preview| build::branch_slug(&preview.branch))
        .collect();
    if let Err(error) = build::evict_targets(context.root, &live_branches) {
        tracing::warn!(%error, "preview target eviction failed");
    }
    let attribution = if context.branch_build {
        Attribution::Branch
    } else {
        Attribution::Cairn
    };
    let width = process_result(outcome, attribution, Phase::RunnerBuild)?;
    Ok(Built { ms, width })
}

/// What the runner build may touch: it writes its target and its own temp,
/// where clang and xcrun make their temporary files, and serves nothing, so
/// it names no port and reaches no socket. It reads its crates from the
/// machine's Cargo registry, which the crate fetch before it has filled.
fn runner_build_sandbox(target: &Path, tmp: &Path) -> PreviewSandbox {
    PreviewSandbox {
        writable: vec![target.to_string_lossy().into_owned()],
        readable: Vec::new(),
        ports: Vec::new(),
        temp: Some(tmp.to_string_lossy().into_owned()),
    }
}

/// What the confined dependency install may touch: bun's cache, which the
/// unconfined fill already holds every tarball in, and its own temp, where a
/// native lifecycle script compiles. It serves nothing, so it names no port
/// and reaches no socket.
fn dependency_install_sandbox(cache: &Path, tmp: &Path) -> PreviewSandbox {
    PreviewSandbox {
        writable: vec![cache.to_string_lossy().into_owned()],
        readable: Vec::new(),
        ports: Vec::new(),
        temp: Some(tmp.to_string_lossy().into_owned()),
    }
}

/// Dependencies for the preview's checkout, without its project setup
/// (`docs/previews.md`, "Dependencies"): main's warm `node_modules` cloned
/// when the branch's manifests equal main's, otherwise bun's cache filled
/// from the lockfile alone and the tree installed confined, from empty.
#[allow(clippy::too_many_arguments)]
async fn install_dependencies(
    orch: &Orchestrator,
    executor_id: &str,
    project_id: &str,
    resolved: &Resolved,
    fence: &ResidencyFence,
    cell: &Path,
    root: &Path,
    tmp: &Path,
    id: &str,
) -> Result<(), Failure> {
    let branch_manifests = dependency_manifests(cell);
    if !branch_manifests.contains_key("bun.lock") {
        return Err(missing_lockfile(
            commit_has_path(&resolved.repo, &resolved.head, "bun.lock"),
            cell,
            &resolved.head,
        ));
    }
    for existing in node_modules_dirs(cell) {
        let _ = std::fs::remove_dir_all(cell.join(existing));
    }
    let inputs_are_mains = branch_manifests == dependency_manifests(&resolved.repo);
    if inputs_are_mains && clone_main_node_modules(&resolved.repo, cell) {
        return Ok(());
    }
    // Ordinary command failures belong to the manifest owner, even when the
    // cache fill disables scripts. Executor failures override that default.
    let attribution = if inputs_are_mains {
        Attribution::Cairn
    } else {
        Attribution::Branch
    };

    let cache = root.join("bun-cache");
    let staged = root.join("deps").join(id);
    let _ = std::fs::remove_dir_all(&staged);
    for (relative, bytes) in &branch_manifests {
        let path = staged.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| cairn_failure(format!("staging dependency manifests: {error}")))?;
        }
        std::fs::write(&path, bytes)
            .map_err(|error| cairn_failure(format!("staging dependency manifests: {error}")))?;
    }
    std::fs::create_dir_all(&cache)
        .map_err(|error| cairn_failure(format!("creating {}: {error}", cache.display())))?;
    let cache_env = (
        "BUN_INSTALL_CACHE_DIR".to_string(),
        cache.to_string_lossy().into_owned(),
    );
    let filled = run_batch(
        orch,
        BatchSpec {
            log_to: id,
            executor_id,
            project_id,
            repo: &resolved.repo,
            commit: &resolved.head,
            bound: Some(fence.clone()),
            header: "preview dependency cache",
            script: dependency_cache_script(&staged, &branch_manifests),
            env: vec![cache_env.clone()],
            sandbox_mode: ProcessSandboxMode::BranchCode,
            preview: None,
            timeout_ms: INSTALL_TIMEOUT_MS,
        },
    )
    .await;
    let _ = std::fs::remove_dir_all(&staged);
    process_result(filled, attribution, Phase::DependencyCache)?;
    let installed = run_batch(
        orch,
        BatchSpec {
            log_to: id,
            executor_id,
            project_id,
            repo: &resolved.repo,
            commit: &resolved.head,
            bound: Some(fence.clone()),
            header: "preview dependency install",
            script: "find . -name node_modules -type d -prune -exec rm -rf {} + ; bun install --frozen-lockfile"
                .into(),
            env: vec![cache_env],
            sandbox_mode: ProcessSandboxMode::Preview,
            preview: Some(dependency_install_sandbox(&cache, tmp)),
            timeout_ms: INSTALL_TIMEOUT_MS,
        },
    )
    .await;
    process_result(installed, attribution, Phase::DependencyInstall).map(|_| ())
}

fn commit_has_path(repo: &Path, commit: &str, path: &str) -> Result<bool, String> {
    let store = cairn_core_base::storage::ObjectStore::new(repo, None)
        .map_err(|error| format!("opening the object store: {error}"))?;
    select::commit_has_path(&store, commit, path)
}

/// Who owns a checkout with no readable `bun.lock`, decided from the commit
/// (`in_commit`, read from its tree in the store) and never from the
/// directory Cairn prepared: the branch only when its commit has none. A
/// commit that has one, or whose tree could not be read, makes the absence
/// Cairn's, since the checkout failed to show what the branch holds.
fn missing_lockfile(in_commit: Result<bool, String>, cell: &Path, commit: &str) -> Failure {
    let lock = cell.join("bun.lock");
    let read = std::fs::read(&lock).err().map_or_else(
        || "it appeared after the read".to_string(),
        |e| e.to_string(),
    );
    match in_commit {
        Ok(false) => branch_failure(format!(
            "the branch has no bun.lock to install from (commit {} has none at its root)",
            short(commit)
        )),
        Ok(true) => cairn_failure(format!(
            "the preview's checkout has no readable bun.lock at {} ({read}), though commit {} has one",
            lock.display(),
            short(commit)
        )),
        Err(error) => cairn_failure(format!(
            "the preview's checkout has no readable bun.lock at {} ({read}), and commit {}'s tree could not be read to say whether the branch has one: {error}",
            lock.display(),
            short(commit)
        )),
    }
}

/// Clone each of main's `node_modules` trees into the cell. False, with
/// nothing left behind, when any cannot be cloned (a different volume, a
/// missing tree), so the caller installs instead.
fn clone_main_node_modules(repo: &Path, cell: &Path) -> bool {
    let trees = node_modules_dirs(repo);
    if trees.is_empty() {
        return false;
    }
    let mut cloned = Vec::new();
    for relative in &trees {
        let (source, destination) = (repo.join(relative), cell.join(relative));
        let Some(parent) = destination.parent() else {
            break;
        };
        if let Some(reason) = cow::probe_pair(&source, parent).ineligible_reason() {
            tracing::info!(%reason, "main's node_modules cannot be cloned into the preview");
            break;
        }
        match cow::clone_tree(&source, &destination, &CloneOptions::default()) {
            Ok(_) => cloned.push(destination),
            Err(error) => {
                tracing::info!(%error, "main's node_modules did not clone into the preview");
                break;
            }
        }
    }
    if cloned.len() == trees.len() {
        return true;
    }
    for partial in cloned {
        let _ = std::fs::remove_dir_all(partial);
    }
    false
}

struct BatchSpec<'a> {
    log_to: &'a str,
    executor_id: &'a str,
    project_id: &'a str,
    repo: &'a Path,
    commit: &'a str,
    bound: Option<ResidencyFence>,
    header: &'a str,
    script: String,
    env: Vec<(String, String)>,
    sandbox_mode: ProcessSandboxMode,
    preview: Option<PreviewSandbox>,
    timeout_ms: u64,
}

enum BatchOutcome {
    Succeeded {
        width: Option<u32>,
    },
    Failed {
        header: String,
        output: String,
        exit_code: Option<i32>,
        timed_out: bool,
    },
    SandboxDenied {
        header: String,
        denial: (String, String),
        output: String,
    },
    Unavailable {
        header: String,
        diagnostic: String,
    },
    Unplaced {
        header: String,
        executor_id: String,
        waited_ms: u64,
        waits_for: Option<String>,
        diagnostic: String,
    },
    Undecodable {
        output: String,
        has_sandbox_denial: bool,
    },
}

impl BatchOutcome {
    fn unavailable(diagnostic: String) -> Self {
        Self::Unavailable {
            header: "executor diagnostic".into(),
            diagnostic,
        }
    }
}

#[derive(Clone, Copy)]
enum Phase {
    CrateFetch,
    RunnerBuild,
    DependencyCache,
    DependencyInstall,
}

impl Phase {
    fn failed(self) -> &'static str {
        match self {
            Self::CrateFetch => "Couldn't fetch the preview runner's crates",
            Self::RunnerBuild => "Couldn't build the preview runner",
            Self::DependencyCache => "Couldn't fill the dependency cache",
            Self::DependencyInstall => "Couldn't install the branch's dependencies",
        }
    }
}

/// Use phase ownership only when the command itself delivered a verdict.
fn process_result(
    outcome: BatchOutcome,
    attribution: Attribution,
    phase: Phase,
) -> Result<Option<u32>, Failure> {
    let failed = phase.failed();
    let (owner, summary, header, output) = match outcome {
        BatchOutcome::Succeeded { width } => return Ok(width),
        BatchOutcome::Failed {
            header,
            output,
            exit_code,
            timed_out,
        } => {
            let summary = if timed_out {
                format!("{failed}: it timed out.")
            } else if let Some(code) = exit_code {
                format!("{failed}: it exited with code {code}.")
            } else {
                failed.into()
            };
            (attribution, summary, header, output)
        }
        BatchOutcome::SandboxDenied {
            header,
            denial: (path, operation),
            output,
        } => {
            let clause = cairn_sandbox::sandbox_denial_clause(Path::new(&path), Some(&operation));
            (
                Attribution::Cairn,
                format!("{failed}: {clause}."),
                header,
                output,
            )
        }
        BatchOutcome::Unavailable { header, diagnostic } => (
            Attribution::Cairn,
            format!("{failed}: the executor could not run it."),
            header,
            diagnostic,
        ),
        BatchOutcome::Unplaced {
            header,
            executor_id,
            waited_ms,
            waits_for,
            diagnostic,
        } => {
            let duration = if waited_ms.is_multiple_of(60_000) {
                format!("{} minutes", waited_ms / 60_000)
            } else {
                format!("{} seconds", waited_ms.div_ceil(1000))
            };
            let reason = waits_for
                .map(|reason| format!(" (waiting for {reason})"))
                .unwrap_or_default();
            (
                Attribution::Cairn,
                format!("{failed}: {executor_id} had no room for it within {duration}{reason}. Restart the preview when {executor_id} is less busy."),
                header,
                diagnostic,
            )
        }
        BatchOutcome::Undecodable {
            output,
            has_sandbox_denial,
        } => (
            if has_sandbox_denial {
                Attribution::Cairn
            } else {
                attribution
            },
            failed.into(),
            "executor output (could not be decoded)".into(),
            output,
        ),
    };
    let mut failure = Failure::new(owner, summary);
    failure.add_section(header, &output);
    Err(failure)
}

fn output_tail(output: &str) -> String {
    const MAX_BYTES: usize = 16 * 1024;
    let mut start = output.len().saturating_sub(MAX_BYTES);
    while !output.is_char_boundary(start) {
        start += 1;
    }
    let mut lines: Vec<_> = output[start..].lines().rev().take(40).collect();
    lines.reverse();
    lines.join("\n")
}

/// One bash item on the colocated executor, through `local`'s ordinary
/// admission. No `-j` is passed: cairn-exec sets `CARGO_BUILD_JOBS` to the
/// width it grants.
fn batch_request(spec: &BatchSpec<'_>, now: u64, request_id: &str) -> CellRequest {
    CellRequest {
        request_id: request_id.to_owned(),
        attempt_id: format!("{request_id}:1"),
        project_id: spec.project_id.to_string(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: spec.project_id.to_string(),
            repository_id: spec.project_id.to_string(),
            absolute_path: spec.repo.to_string_lossy().into_owned(),
        },
        base_commit: spec.commit.to_string(),
        publication: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
        command_class: CellCommandClass::classify(&spec.script),
        placement_work_class: PlacementWorkClass::DevInstances,
        command: spec.header.to_string(),
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: now.saturating_add(PLACEMENT_WAIT_MS.min(spec.timeout_ms)),
        waiting_since_unix_ms: now,
        timeout_ms: spec.timeout_ms,
        mutation_policy: cairn_common::executor_protocol::MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: Some(spec.executor_id.to_string()),
        placement_mobility: PlacementMobility::PinnedOrColocated,
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        home_affinity: None,
    }
}

async fn run_batch(orch: &Orchestrator, spec: BatchSpec<'_>) -> BatchOutcome {
    let now = now_ms();
    let request_id = uuid::Uuid::new_v4().to_string();
    let request = batch_request(&spec, now, &request_id);
    let horizon = request.wait_horizon_unix_ms;
    let identity = (request_id.clone(), request.attempt_id.clone());
    let executor_name = orch.fleet.executor_name_for_text(spec.executor_id);
    let batch = ProcessBatch {
        grant_widening: None,
        files: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: spec.sandbox_mode,
        containment: None,
        timeout_bases: Vec::new(),
        items: vec![ProcessBatchItem {
            stop_grace_ms: None,
            stated_admission: None,
            header: spec.header.to_string(),
            stream_id: format!("{request_id}:item-0"),
            execution: ProcessBatchExecution::Direct,
            program: "/bin/bash".into(),
            args: vec!["-c".into(), spec.script],
            env: spec.env,
            stdin: None,
            timeout_ms: spec.timeout_ms,
            silence_bound_ms: 0,
            command_resource_identity: None,
            verdict_environment_names: Vec::new(),
            sandbox_mode: None,
            environment: Default::default(),
        }],
        runtime_packages: Vec::new(),
        runner_context_id: None,
        execution_residency: spec.bound,
        node_scratch: None,
        preview: spec.preview,
    };
    let submission = orch.fleet.submit_preview_batch(orch, request, batch);
    tokio::pin!(submission);
    let period = Duration::from_secs(15);
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut parked_reason = None;
    let mut started = false;
    let start_line = || format!("[cairn] {} started on {executor_name}", spec.header);
    let outcome = loop {
        tokio::select! {
            biased;
            outcome = &mut submission => break outcome,
            _ = ticker.tick(), if !started => {
                let parked = orch.fleet.parked_against(spec.executor_id)
                    .into_iter().find(|entry| entry.request_id == request_id);
                if orch.fleet.preview_batch_claimed(&identity) {
                    started = true;
                    log_line(spec.log_to, start_line()).await;
                } else if let Some(entry) = parked {
                    if note_parked(&mut parked_reason, entry.waits_for) {
                        let reason = parked_reason.as_ref().and_then(|reason| reason.as_deref());
                        let wait = reason.map(|reason| format!("waiting for {executor_name}: {reason}"))
                            .unwrap_or_else(|| format!("waiting for a machine ({executor_name})"));
                        let seconds = now_ms().saturating_sub(now) / 1000;
                        log_line(spec.log_to, format!("[cairn] {} is {wait} ({seconds} s so far)", spec.header)).await;
                    }
                }
            }
        }
    };
    if !started
        && matches!(
            outcome,
            CellOutcome::Completed { .. } | CellOutcome::FailedAfterExecution { .. }
        )
    {
        log_line(spec.log_to, start_line()).await;
    }
    let outcome = placement_outcome(
        outcome,
        &executor_name,
        horizon.saturating_sub(now),
        (!started && (parked_reason.is_some() || now_ms() >= horizon))
            .then(|| parked_reason.flatten()),
    );
    let status = match &outcome {
        BatchOutcome::Succeeded { .. } => "finished",
        BatchOutcome::Unplaced { .. } => "could not get a machine",
        _ => "failed",
    };
    log_line(spec.log_to, format!("[cairn] {} {status}", spec.header)).await;
    outcome
}

fn note_parked(previous: &mut Option<Option<String>>, reason: Option<String>) -> bool {
    if previous.as_ref() == Some(&reason) {
        return false;
    }
    *previous = Some(reason);
    true
}

fn placement_outcome(
    outcome: CellOutcome,
    executor_id: &str,
    waited_ms: u64,
    parked: Option<Option<String>>,
) -> BatchOutcome {
    match (outcome, parked) {
        (
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::NoMatchingExecutor { .. },
                diagnostic,
            },
            Some(waits_for),
        ) => BatchOutcome::Unplaced {
            header: "fleet placement diagnostic".into(),
            executor_id: executor_id.into(),
            waited_ms,
            waits_for,
            diagnostic,
        },
        (outcome, _) => batch_outcome(outcome),
    }
}

// Classify the executor's typed envelope, never text emitted by a process.
fn batch_outcome(outcome: CellOutcome) -> BatchOutcome {
    match outcome {
        CellOutcome::Completed {
            exit_code: Some(0),
            timed_out: false,
            metadata,
            ..
        } => BatchOutcome::Succeeded {
            width: metadata
                .allocation
                .and_then(|allocation| allocation.build_jobs)
                .map(|jobs| jobs.jobs),
        },
        CellOutcome::Completed {
            output,
            sandbox_denials,
            exit_code,
            timed_out,
            ..
        } => {
            // Only kernel evidence supplies an operation; branch text cannot override phase ownership.
            // Path evidence is a denial the preview policy did not expect: the probes toolchains
            // tolerate are refused without a tagged violation (`cairn_sandbox::preview_quiet_probes`).
            let denial = sandbox_denials.iter().find_map(|evidence| {
                match (&evidence.denial, evidence.operation.as_deref()) {
                    (SandboxDenial::Path(path), Some(operation)) if !operation.is_empty() => {
                        Some((path.clone(), operation.to_owned()))
                    }
                    _ => None,
                }
            });
            let item = match serde_json::from_str::<Vec<ProcessBatchItemOutcome>>(&output) {
                Ok(items) => items.into_iter().next().or_else(|| {
                    tracing::warn!("preview executor returned an empty item array");
                    None
                }),
                Err(error) => {
                    tracing::warn!(%error, "could not decode preview executor output");
                    None
                }
            };
            let Some(item) = item else {
                return BatchOutcome::Undecodable {
                    output,
                    has_sandbox_denial: denial.is_some(),
                };
            };
            if let Some((path, operation)) = denial {
                let note = cairn_sandbox::sandbox_denial_note(Path::new(&path), Some(&operation));
                // The executor can also append the same note to the item body.
                let output = item.body.replace(&format!("\n\n{note}"), "");
                BatchOutcome::SandboxDenied {
                    header: item.header,
                    denial: (path, operation),
                    output,
                }
            } else if item.stop == Some(CommandStop::Cancelled) {
                BatchOutcome::Unavailable {
                    header: item.header,
                    diagnostic: item.body,
                }
            } else {
                BatchOutcome::Failed {
                    header: item.header,
                    output: item.body,
                    exit_code,
                    timed_out,
                }
            }
        }
        CellOutcome::Unavailable { diagnostic, .. }
        | CellOutcome::FailedAfterExecution { diagnostic, .. }
        | CellOutcome::StorageFailure { diagnostic, .. } => BatchOutcome::unavailable(diagnostic),
        CellOutcome::Cancelled { .. } => BatchOutcome::unavailable("cancelled".into()),
    }
}

/// Poll a local preview process until it answers, failing early if it exits.
async fn wait_for(
    port: u16,
    exits: &Exits,
    key: &str,
    attribution: Attribution,
) -> Result<(), Failure> {
    let (name, url) = if key == VITE_KEY {
        ("Vite", format!("http://localhost:{port}/"))
    } else {
        (
            "The preview runner",
            format!("http://127.0.0.1:{port}/api/health"),
        )
    };
    let client = cairn_tls::client_builder()
        .timeout(Duration::from_secs(5))
        .no_proxy()
        .build()
        .map_err(|error| cairn_failure(format!("building a readiness client: {error}")))?;
    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        if let Some((_, code)) = exits
            .lock()
            .unwrap()
            .iter()
            .find(|(process, _)| process == key)
        {
            let status = code.map_or_else(String::new, |code| format!(" with code {code}"));
            return Err(Failure::new(
                attribution,
                format!("{name} exited{status} before it answered on port {port}."),
            ));
        }
        if let Ok(response) = client.get(url.as_str()).send().await {
            if response.status().is_success() {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(Failure::new(
                attribution,
                format!(
                    "{name} did not answer on port {port} within {} seconds.",
                    READY_TIMEOUT.as_secs()
                ),
            ));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Request the app's entry once, so Vite discovers and optimizes its
/// dependencies before the first page load rather than reloading it.
async fn warm_dependency_optimizer(vite_port: u16) {
    let Ok(client) = cairn_tls::client_builder()
        .timeout(Duration::from_secs(120))
        .no_proxy()
        .build()
    else {
        return;
    };
    for path in ["/", "/src/main.tsx", "/@vite/client"] {
        let _ = client
            .get(format!("http://localhost:{vite_port}{path}"))
            .send()
            .await;
    }
}

/// Whether `port` stops answering within [`PORT_RELEASE_TIMEOUT`].
async fn wait_port_free(port: u16) -> bool {
    let deadline = Instant::now() + PORT_RELEASE_TIMEOUT;
    loop {
        if !port_answers(port) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Leave nothing of a preview on the host. Returns what could not be
/// verified.
async fn teardown(orch: &Orchestrator, mut live: LivePreview) -> Vec<String> {
    let mut problems = Vec::new();
    if let Some(keepalive) = live.keepalive.take() {
        keepalive.abort();
    }
    if let Some(fence) = live.fence.take() {
        for key in [VITE_KEY, RUNNER_KEY] {
            if let Err(diagnostic) = crate::fleet::residency::stop(orch, &fence, key).await {
                problems.push(format!("stopping {key}: {diagnostic}"));
            }
        }
        if let Err(diagnostic) = crate::fleet::residency::release(orch, &fence).await {
            problems.push(format!("releasing the residency: {diagnostic}"));
        }
    }
    live.events.take();
    for port in live.ports() {
        if !wait_port_free(port).await {
            problems.push(format!("port {port} still answers"));
        }
    }
    if let Some(home) = live.runner_home.take() {
        if let Err(error) = std::fs::remove_dir_all(&home) {
            if error.kind() != std::io::ErrorKind::NotFound {
                problems.push(format!("deleting {}: {error}", home.display()));
            }
        }
    }
    if let Ok(root) = previews_root(orch) {
        let _ = std::fs::remove_dir_all(root.join("tmp").join(&live.id));
        let _ = std::fs::remove_dir_all(root.join("deps").join(&live.id));
    }
    let _ = live.settled.send(true);
    if live.kind == Some(RunnerKind::Shared) {
        reconcile_shared(orch, &live.project_id).await;
    }
    problems
}

#[cfg(test)]
mod tests;
