//! One build per distinct closure, however many requesters ask for it.
//!
//! A request becomes a [`BuildKey`]; the first requester for a key leads a
//! build on a blocking thread, which writes each validated pack into the
//! pack cache and announces it through a `watch` channel. Every requester,
//! leader or not, is a reader: it writes its own Begin record with its own
//! coordinate, then streams each announced pack from disk through its own
//! bounded channel, so a slow reader stalls only itself. A build whose last
//! reader leaves before it is done is cancelled and its packs deleted; one
//! that completes stays as a cache entry until it idles out or the cache
//! needs its bytes.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use cairn_codec::transfer::{CancelToken, PackLimits, ValidatedPackFile};
use cairn_common::executor_protocol::{
    object_fetch_stream, GitObjectFormat, ObjectFetchFailure, ObjectFetchFailureCode,
    ObjectTransferCoordinate, RepositoryIdentity,
};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::sync::{mpsc, watch};

use crate::{
    bounded_pack_failure, reclaim_stale_fetch_scratch, sha256_file, PackSource, RunnerFetchStream,
    FETCH_STREAM_CHANNEL_CHUNKS, FETCH_STREAM_CHUNK_BYTES,
};

/// How long a completed build stays cached after its last stream started.
pub const DEFAULT_IDLE_TTL: Duration = Duration::from_secs(15 * 60);

/// What makes two requests the same build. Builds are never merged by want
/// alone: two requesters holding different haves are owed different packs.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BuildKey {
    pub repository_id: String,
    pub object_format: String,
    pub want: String,
    /// SHA-256 of the effective haves, sorted and newline-joined.
    pub haves_digest: String,
    pub limits: PackLimits,
}

impl BuildKey {
    pub fn new(
        repository: &RepositoryIdentity,
        want: &str,
        effective_haves: &[String],
        limits: PackLimits,
    ) -> Self {
        Self {
            repository_id: repository.repository_id.clone(),
            object_format: match repository.object_format {
                GitObjectFormat::Sha1 => "sha1".into(),
            },
            want: want.to_owned(),
            haves_digest: hex::encode(Sha256::digest(effective_haves.join("\n").as_bytes())),
            limits,
        }
    }

    /// The key as a fixed-width name, for the build's cache directory.
    pub fn hex(&self) -> String {
        let limits = format!("{:?}", self.limits);
        let mut hasher = Sha256::new();
        for part in [
            self.repository_id.as_str(),
            &self.object_format,
            &self.want,
            &self.haves_digest,
            &limits,
        ] {
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        hex::encode(hasher.finalize())
    }
}

/// The haves a build is keyed and built on, from the ones the source holds.
///
/// A requester holding every direct parent of `want` holds the parents'
/// whole closures, so `want --not parents` already omits everything it has;
/// whatever else it holds (other branches, older heads) cannot narrow the
/// pack further except by objects `want` shares with unrelated history.
/// Keying on the parents alone lets requesters with different side branches
/// share one build. Without every parent, the full set is the only sound
/// narrowing. A requester that already holds `want` is owed no objects.
fn effective_haves(want: &str, parents: &[String], mut known: Vec<String>) -> Vec<String> {
    known.sort();
    known.dedup();
    if known
        .binary_search_by(|have| have.as_str().cmp(want))
        .is_ok()
    {
        return vec![want.to_owned()];
    }
    if !parents.is_empty()
        && parents
            .iter()
            .all(|parent| known.binary_search(parent).is_ok())
    {
        let mut parents = parents.to_vec();
        parents.sort();
        parents.dedup();
        return parents;
    }
    known
}

/// A fetch whose requester has been authorized for this repository and want:
/// by its bearer token and request authority on the runner, by the grant
/// verifier on a mirror. The coalescer serves nothing else, and serves one
/// only the request its scope covers.
#[derive(Clone, Debug)]
pub struct AuthorizedFetch {
    repository_id: String,
    want_commit: String,
    coordinate: ObjectTransferCoordinate,
    grant_id: Option<String>,
}

impl AuthorizedFetch {
    /// Construct only once the request has passed its authorization check;
    /// holding one is the coalescer's proof that it did.
    pub fn new(
        repository_id: impl Into<String>,
        want_commit: impl Into<String>,
        coordinate: ObjectTransferCoordinate,
        grant_id: Option<String>,
    ) -> Self {
        Self {
            repository_id: repository_id.into(),
            want_commit: want_commit.into(),
            coordinate,
            grant_id,
        }
    }

    pub fn repository_id(&self) -> &str {
        &self.repository_id
    }

    pub fn want_commit(&self) -> &str {
        &self.want_commit
    }

    pub fn coordinate(&self) -> &ObjectTransferCoordinate {
        &self.coordinate
    }

    pub fn grant_id(&self) -> Option<&str> {
        self.grant_id.as_deref()
    }

    fn covers(&self, request: &PackRequest) -> Result<(), ObjectFetchFailure> {
        if self.repository_id == request.repository.repository_id
            && self.coordinate.repository == request.repository
            && self.want_commit == request.want_commit
        {
            return Ok(());
        }
        Err(ObjectFetchFailure::new(
            ObjectFetchFailureCode::StaleAuthorization,
            format!(
                "the fetch is authorized for {} in repository {}, not {} in repository {}",
                self.want_commit,
                self.repository_id,
                request.want_commit,
                request.repository.repository_id
            ),
        ))
    }
}

/// What a requester asks of a source.
pub struct PackRequest {
    pub source: Arc<dyn PackSource>,
    /// Where a build spools its listing and candidate packs. It holds nothing
    /// else: stale entries in it are swept.
    pub spool: PathBuf,
    pub repository: RepositoryIdentity,
    pub want_commit: String,
    pub have_commits: Vec<String>,
    pub limits: PackLimits,
}

/// How a stream's packs came to exist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuildKind {
    /// This request led the build.
    Built,
    /// This request joined a build already running.
    Coalesced,
    /// This request read a completed build from the cache.
    Cached,
}

impl BuildKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Built => "built",
            Self::Coalesced => "coalesced",
            Self::Cached => "cached",
        }
    }
}

/// How one stream ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamResult {
    /// The End record was sent.
    Served,
    /// Refused, before the stream began or by its Error record.
    Refused(ObjectFetchFailure),
    /// The requester stopped reading.
    Disconnected,
    /// The coalescer was shut down under it.
    Aborted,
}

/// One stream's account, delivered once for every [`Coalescer::open`].
#[derive(Clone, Debug)]
pub struct StreamOutcome {
    pub coordinate: ObjectTransferCoordinate,
    pub grant_id: Option<String>,
    pub want_commit: String,
    /// `None` when the request was refused before it reached a build.
    pub kind: Option<BuildKind>,
    pub packs: u64,
    pub objects: u64,
    pub bytes: u64,
    /// How long the build took, once it is done.
    pub build_ms: Option<u64>,
    pub result: StreamResult,
}

/// Running totals since the coalescer was made.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoalescerCounters {
    pub built: u64,
    pub coalesced: u64,
    pub cached: u64,
    /// Pack bytes streamed to requesters.
    pub bytes: u64,
}

#[derive(Clone, Debug)]
struct PackMeta {
    sequence: u64,
    bytes: u64,
    sha256: String,
    pack_checksum: String,
    object_count: u64,
}

#[derive(Clone, Debug, Default)]
struct BuildProgress {
    shallow: Vec<String>,
    packs: Vec<PackMeta>,
    done: Option<Result<(), ObjectFetchFailure>>,
    build_ms: u64,
}

struct Build {
    key: BuildKey,
    /// `<pack cache>/<key hex>-<serial>`: unique per build, so a doomed
    /// build's late deletion never reaches a newer build of the same key.
    dir: PathBuf,
    cancel: CancelToken,
    progress: watch::Sender<BuildProgress>,
    state: Mutex<BuildState>,
}

#[derive(Default)]
struct BuildState {
    /// Readers holding the build, each until its file handles are closed.
    readers: usize,
    leader_running: bool,
    /// Out of the table, to be deleted once nothing holds it.
    doomed: bool,
    deleted: bool,
}

impl BuildState {
    /// Whether the build's directory should be deleted now; true once.
    fn retire(&mut self) -> bool {
        if self.doomed && self.readers == 0 && !self.leader_running && !self.deleted {
            self.deleted = true;
            return true;
        }
        false
    }
}

struct Entry {
    build: Arc<Build>,
    last_start: Instant,
    /// Set once the build completed and every pack was written and hashed:
    /// only then is it a cache hit, and only then does it count against the
    /// cap.
    published_bytes: Option<u64>,
}

#[derive(Default)]
struct Table {
    builds: HashMap<BuildKey, Entry>,
    cached_bytes: u64,
    serial: u64,
}

struct Shared {
    cache_dir: PathBuf,
    cap_bytes: u64,
    idle_ttl: Duration,
    table: Mutex<Table>,
    closed: AtomicBool,
    shutdown: watch::Sender<bool>,
    /// Leaders and readers alive, for [`Coalescer::cancel_all`] to wait on.
    activity: watch::Sender<usize>,
    built: AtomicU64,
    coalesced: AtomicU64,
    cached: AtomicU64,
    bytes: AtomicU64,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Delete a retired build's directory off the async workers: a build can
/// hold hundreds of megabytes of packs, and unlinking them on a busy disk
/// must not stall the runtime. Safe to finish late because every build's
/// directory is unique (`<key hex>-<serial>`), so it never reaches a newer
/// build, and a directory already gone is not an error. `hold` keeps
/// [`Coalescer::cancel_all`] waiting until the directory is gone; a site that
/// can run during a cancel passes one.
fn discard_build_dir(dir: PathBuf, hold: Option<Active>) {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            handle.spawn_blocking(move || {
                remove_build_dir(&dir);
                drop(hold);
            });
        }
        Err(_) => remove_build_dir(&dir),
    }
}

fn remove_build_dir(dir: &Path) {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => log::warn!(
            "could not remove pack cache entry {}: {error}",
            dir.display()
        ),
    }
}

fn remove_entry(table: &mut Table, build: &Arc<Build>) {
    if !table
        .builds
        .get(&build.key)
        .is_some_and(|entry| Arc::ptr_eq(&entry.build, build))
    {
        return;
    }
    if let Some(bytes) = table
        .builds
        .remove(&build.key)
        .and_then(|entry| entry.published_bytes)
    {
        table.cached_bytes = table.cached_bytes.saturating_sub(bytes);
    }
}

fn closed_failure() -> ObjectFetchFailure {
    ObjectFetchFailure::new(
        ObjectFetchFailureCode::ServiceUnavailable,
        "the pack server is shutting down",
    )
}

fn integrity_failure(detail: String) -> ObjectFetchFailure {
    ObjectFetchFailure::new(ObjectFetchFailureCode::Integrity, detail)
}

/// Counts toward [`Shared::activity`] while it lives.
struct Active(Arc<Shared>);

impl Active {
    fn new(shared: &Arc<Shared>) -> Self {
        shared.activity.send_modify(|active| *active += 1);
        Self(shared.clone())
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.0.activity.send_modify(|active| *active -= 1);
    }
}

/// A reader's hold on its build. The last reader to leave a build that is
/// not done cancels it.
struct Reader {
    build: Arc<Build>,
    _active: Active,
}

impl Drop for Reader {
    fn drop(&mut self) {
        let shared = &self._active.0;
        let build = &self.build;
        let (delete, settle) = {
            let mut table = lock(&shared.table);
            let mut state = lock(&build.state);
            state.readers -= 1;
            let mut settle = false;
            if state.readers == 0 {
                if build.progress.borrow().done.is_none() {
                    build.cancel.cancel();
                    remove_entry(&mut table, build);
                    state.doomed = true;
                } else {
                    settle = true;
                }
            }
            (state.retire(), settle)
        };
        if delete {
            discard_build_dir(build.dir.clone(), Some(Active::new(shared)));
        }
        if settle {
            shared.enforce_cap();
        }
    }
}

/// Delivers a stream's [`StreamOutcome`] exactly once, when dropped.
struct Report {
    outcome: StreamOutcome,
    sink: Option<Box<dyn FnOnce(StreamOutcome) + Send>>,
}

impl Report {
    fn refuse(mut self, failure: ObjectFetchFailure) -> ObjectFetchFailure {
        self.outcome.result = StreamResult::Refused(failure.clone());
        failure
    }
}

impl Drop for Report {
    fn drop(&mut self) {
        if let Some(sink) = self.sink.take() {
            sink(self.outcome.clone());
        }
    }
}

/// Builds each distinct closure once and serves it to every requester from
/// its pack cache. Cheap to clone; clones share one cache.
#[derive(Clone)]
pub struct Coalescer(Arc<Shared>);

impl Coalescer {
    /// A coalescer over `cache_dir`, which it owns outright: whatever is
    /// there is deleted, because the cache's index lives only in memory and
    /// a previous process's entries are unknown to this one.
    pub fn new(cache_dir: PathBuf, cap_bytes: u64, idle_ttl: Duration) -> Self {
        remove_build_dir(&cache_dir);
        if let Err(error) = std::fs::create_dir_all(&cache_dir) {
            log::warn!(
                "could not create pack cache {}: {error}",
                cache_dir.display()
            );
        }
        Self(Arc::new(Shared {
            cache_dir,
            cap_bytes,
            idle_ttl,
            table: Mutex::default(),
            closed: AtomicBool::new(false),
            shutdown: watch::Sender::new(false),
            activity: watch::Sender::new(0),
            built: AtomicU64::new(0),
            coalesced: AtomicU64::new(0),
            cached: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }))
    }

    pub fn counters(&self) -> CoalescerCounters {
        CoalescerCounters {
            built: self.0.built.load(Ordering::Relaxed),
            coalesced: self.0.coalesced.load(Ordering::Relaxed),
            cached: self.0.cached.load(Ordering::Relaxed),
            bytes: self.0.bytes.load(Ordering::Relaxed),
        }
    }

    /// Begin serving `request` to the requester `fetch` authorizes.
    ///
    /// Resolves once the closure's first pack is built (or it is known to
    /// need none), so a refusal decided before any byte is sent (an
    /// authorization that does not cover the request, an unknown commit, an
    /// object no pack can hold among the first) is an ordinary typed error. A
    /// failure after that ends the stream with its Error record.
    ///
    /// A have the source does not hold narrows nothing and is dropped, rather
    /// than failing the fetch: a requester offers its checkouts' heads, and
    /// one may stand on a commit the source has not received.
    ///
    /// `on_outcome` is called exactly once, when the stream ends or the
    /// request is refused.
    pub async fn open(
        &self,
        request: PackRequest,
        fetch: AuthorizedFetch,
        on_outcome: impl FnOnce(StreamOutcome) + Send + 'static,
    ) -> Result<RunnerFetchStream, ObjectFetchFailure> {
        let mut report = Report {
            outcome: StreamOutcome {
                coordinate: fetch.coordinate.clone(),
                grant_id: fetch.grant_id.clone(),
                want_commit: request.want_commit.clone(),
                kind: None,
                packs: 0,
                objects: 0,
                bytes: 0,
                build_ms: None,
                result: StreamResult::Disconnected,
            },
            sink: Some(Box::new(on_outcome)),
        };
        if self.0.closed.load(Ordering::SeqCst) {
            return Err(report.refuse(closed_failure()));
        }
        if let Err(failure) = fetch.covers(&request) {
            return Err(report.refuse(failure));
        }
        let prepared = {
            let source = request.source.clone();
            let want = request.want_commit.clone();
            let haves = request.have_commits.clone();
            tokio::task::spawn_blocking(move || prepare(source.as_ref(), &want, &haves))
                .await
                .unwrap_or_else(|_| {
                    Err(ObjectFetchFailure::new(
                        ObjectFetchFailureCode::PackConstruction,
                        "preparing the object fetch panicked",
                    ))
                })
        };
        let haves = match prepared {
            Ok(haves) => haves,
            Err(failure) => return Err(report.refuse(failure)),
        };
        let key = BuildKey::new(
            &request.repository,
            &request.want_commit,
            &haves,
            request.limits,
        );
        self.0.enforce_cap();
        let Some((reader, kind, leader)) = self.0.join_or_lead(key) else {
            return Err(report.refuse(closed_failure()));
        };
        report.outcome.kind = Some(kind);
        if let Some(leader_active) = leader {
            let shared = self.0.clone();
            let build = reader.build.clone();
            let source = request.source;
            let spool = request.spool;
            let limits = request.limits;
            tokio::task::spawn_blocking(move || {
                let _active = leader_active;
                let started = Instant::now();
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    lead(&build, source.as_ref(), &haves, limits, &spool)
                }))
                .unwrap_or_else(|_| {
                    Err(ObjectFetchFailure::new(
                        ObjectFetchFailureCode::PackConstruction,
                        "the pack build panicked",
                    ))
                });
                shared.finish(&build, result, started.elapsed());
            });
        }

        let mut progress = reader.build.progress.subscribe();
        let mut shutdown = self.0.shutdown.subscribe();
        let first = tokio::select! {
            biased;
            () = shut(&mut shutdown) => Err(closed_failure()),
            first = first_step(&mut progress) => first,
        };
        if let Err(failure) = first {
            return Err(report.refuse(failure));
        }
        let (sender, chunks) = mpsc::channel(FETCH_STREAM_CHANNEL_CHUNKS);
        tokio::spawn(serve(self.0.clone(), reader, fetch, sender, report));
        Ok(RunnerFetchStream { chunks })
    }

    /// Stop serving: refuse new requests, cancel every build, end every
    /// stream, and return once every build's git processes are reaped and
    /// every stream has closed its files. The cache's entries are deleted.
    pub async fn cancel_all(&self) {
        self.0.closed.store(true, Ordering::SeqCst);
        self.0.shutdown.send_replace(true);
        let deletable = {
            let mut table = lock(&self.0.table);
            table.cached_bytes = 0;
            table
                .builds
                .drain()
                .filter_map(|(_, entry)| {
                    entry.build.cancel.cancel();
                    let mut state = lock(&entry.build.state);
                    state.doomed = true;
                    state.retire().then(|| entry.build.dir.clone())
                })
                .collect::<Vec<_>>()
        };
        let remove = move || {
            for dir in deletable {
                remove_build_dir(&dir);
            }
        };
        // `try_reclaim` drives this through `block_on` on a thread that may
        // have no runtime entered; there it is already off the workers.
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let _ = handle.spawn_blocking(remove).await;
            }
            Err(_) => remove(),
        }
        let mut activity = self.0.activity.subscribe();
        let _ = activity.wait_for(|active| *active == 0).await;
    }
}

impl Shared {
    /// Join the build for `key`, or start it. `None` once shut down. The
    /// second value is the leader's activity hold when this request leads.
    fn join_or_lead(
        self: &Arc<Self>,
        key: BuildKey,
    ) -> Option<(Reader, BuildKind, Option<Active>)> {
        let mut table = lock(&self.table);
        if self.closed.load(Ordering::SeqCst) {
            return None;
        }
        let now = Instant::now();
        if let Some(entry) = table.builds.get_mut(&key) {
            entry.last_start = now;
            let kind = if entry.published_bytes.is_some() {
                self.cached.fetch_add(1, Ordering::Relaxed);
                BuildKind::Cached
            } else {
                self.coalesced.fetch_add(1, Ordering::Relaxed);
                BuildKind::Coalesced
            };
            let build = entry.build.clone();
            lock(&build.state).readers += 1;
            return Some((
                Reader {
                    build,
                    _active: Active::new(self),
                },
                kind,
                None,
            ));
        }
        table.serial += 1;
        let build = Arc::new(Build {
            dir: self
                .cache_dir
                .join(format!("{}-{}", key.hex(), table.serial)),
            key: key.clone(),
            cancel: CancelToken::new(),
            progress: watch::Sender::new(BuildProgress::default()),
            state: Mutex::new(BuildState {
                readers: 1,
                leader_running: true,
                ..BuildState::default()
            }),
        });
        table.builds.insert(
            key,
            Entry {
                build: build.clone(),
                last_start: now,
                published_bytes: None,
            },
        );
        self.built.fetch_add(1, Ordering::Relaxed);
        Some((
            Reader {
                build,
                _active: Active::new(self),
            },
            BuildKind::Built,
            Some(Active::new(self)),
        ))
    }

    /// Record a leader's end: publish a completed build as a cache entry, or
    /// take a failed or cancelled one out of the table.
    fn finish(&self, build: &Arc<Build>, result: Result<(), ObjectFetchFailure>, took: Duration) {
        let build_ms = took.as_millis() as u64;
        let (delete, published) = {
            let mut table = lock(&self.table);
            let mut state = lock(&build.state);
            state.leader_running = false;
            let mut published = false;
            match result {
                Ok(()) => {
                    let bytes = build
                        .progress
                        .borrow()
                        .packs
                        .iter()
                        .map(|pack| pack.bytes)
                        .sum();
                    build.progress.send_modify(|progress| {
                        progress.done = Some(Ok(()));
                        progress.build_ms = build_ms;
                    });
                    if let Some(entry) = table
                        .builds
                        .get_mut(&build.key)
                        .filter(|entry| Arc::ptr_eq(&entry.build, build))
                    {
                        entry.published_bytes = Some(bytes);
                        published = true;
                    }
                    if published {
                        table.cached_bytes += bytes;
                    }
                }
                Err(failure) => {
                    remove_entry(&mut table, build);
                    state.doomed = true;
                    build.progress.send_modify(|progress| {
                        progress.done = Some(Err(failure));
                        progress.build_ms = build_ms;
                    });
                }
            }
            (state.retire(), published)
        };
        // A leader finishes on the blocking pool, under the leader's own
        // activity hold, so this unlinks in place and cancel_all waits for it.
        if delete {
            remove_build_dir(&build.dir);
        }
        if published {
            self.enforce_cap();
        }
    }

    /// Take `build` out of the cache because one of its packs failed
    /// verification; it is deleted once its readers have left.
    fn evict(&self, build: &Arc<Build>) {
        let delete = {
            let mut table = lock(&self.table);
            let mut state = lock(&build.state);
            remove_entry(&mut table, build);
            state.doomed = true;
            state.retire()
        };
        if delete {
            discard_build_dir(build.dir.clone(), None);
        }
    }

    /// Drop completed entries past their idle TTL, then the least recently
    /// started until the cache is within its cap. An entry with a reader is
    /// never dropped.
    fn enforce_cap(&self) {
        let deletable = {
            let mut table = lock(&self.table);
            let now = Instant::now();
            let mut published = table
                .builds
                .iter()
                .filter(|(_, entry)| entry.published_bytes.is_some())
                .map(|(key, entry)| (entry.last_start, key.clone()))
                .collect::<Vec<_>>();
            published.sort_by_key(|(last_start, _)| *last_start);
            let mut deletable = Vec::new();
            for (last_start, key) in published {
                let idle = now.duration_since(last_start) >= self.idle_ttl;
                if !idle && table.cached_bytes <= self.cap_bytes {
                    break;
                }
                let build = table.builds[&key].build.clone();
                let mut state = lock(&build.state);
                if state.readers > 0 {
                    continue;
                }
                remove_entry(&mut table, &build);
                state.doomed = true;
                if state.retire() {
                    deletable.push(build.dir.clone());
                }
            }
            deletable
        };
        for dir in deletable {
            discard_build_dir(dir, None);
        }
    }
}

/// Resolve the want and the haves the build is keyed on.
fn prepare(
    source: &dyn PackSource,
    want: &str,
    haves: &[String],
) -> Result<Vec<String>, ObjectFetchFailure> {
    let unresolvable = || {
        ObjectFetchFailure::new(
            ObjectFetchFailureCode::CommitUnresolvable,
            format!("the source cannot resolve commit {want}"),
        )
    };
    let construction =
        |error: String| ObjectFetchFailure::new(ObjectFetchFailureCode::PackConstruction, error);
    if source
        .known_commits(&[want.to_owned()])
        .map_err(|_| unresolvable())?
        .is_empty()
    {
        return Err(unresolvable());
    }
    let known = source.known_commits(haves).map_err(construction)?;
    if known.is_empty() {
        return Ok(known);
    }
    let parents = source.parents(want).map_err(construction)?;
    Ok(effective_haves(want, &parents, known))
}

fn pack_file_name(sequence: u64) -> String {
    format!("{sequence}.pack")
}

/// The leader's work: the boundary, then each pack into the cache.
fn lead(
    build: &Build,
    source: &dyn PackSource,
    haves: &[String],
    limits: PackLimits,
    spool: &Path,
) -> Result<(), ObjectFetchFailure> {
    let want = &build.key.want;
    let construction =
        |error: String| ObjectFetchFailure::new(ObjectFetchFailureCode::PackConstruction, error);
    let shallow = source.shallow_boundary(want).map_err(construction)?;
    if shallow.len() > object_fetch_stream::MAX_SHALLOW_COMMITS {
        return Err(ObjectFetchFailure::new(
            ObjectFetchFailureCode::ShallowBoundaryTooWide,
            format!(
                "the source's shallow boundary for {want} is {} commits, over the transfer limit of {}",
                shallow.len(),
                object_fetch_stream::MAX_SHALLOW_COMMITS
            ),
        ));
    }
    build
        .progress
        .send_modify(|progress| progress.shallow = shallow);
    std::fs::create_dir_all(spool)
        .map_err(|error| construction(format!("creating object fetch spool: {error}")))?;
    reclaim_stale_fetch_scratch(spool);
    std::fs::create_dir_all(&build.dir)
        .map_err(|error| construction(format!("creating pack cache entry: {error}")))?;
    let mut sequence = 0u64;
    source
        .build_bounded_packs(want, haves, limits, spool, &build.cancel, &mut |pack| {
            if build.cancel.is_cancelled() {
                return Err("the pack build was cancelled".into());
            }
            let meta = write_cached_pack(&build.dir, sequence, &pack)?;
            drop(pack);
            build
                .progress
                .send_modify(|progress| progress.packs.push(meta));
            sequence += 1;
            Ok(())
        })
        .map(|_| ())
        .map_err(bounded_pack_failure)
}

/// Copy a validated pack into the build's cache directory under its
/// sequence number, hashing it on the way: a temporary file, flushed to disk,
/// then renamed, so a pack a reader can see is always whole.
fn write_cached_pack(
    dir: &Path,
    sequence: u64,
    pack: &ValidatedPackFile,
) -> Result<PackMeta, String> {
    use std::io::{Read, Write};
    let failed = |error: std::io::Error| format!("caching built pack {sequence}: {error}");
    let temporary = dir.join(format!(".{sequence}.pack.tmp"));
    let mut source = std::fs::File::open(&pack.pack_path).map_err(failed)?;
    let mut target = std::fs::File::create(&temporary).map_err(failed)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; FETCH_STREAM_CHUNK_BYTES];
    let mut written = 0u64;
    loop {
        let read = source.read(&mut buffer).map_err(failed)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        target.write_all(&buffer[..read]).map_err(failed)?;
        written += read as u64;
    }
    if written != pack.manifest.pack_bytes {
        return Err(format!(
            "built pack {sequence} changed while it was cached: {written} of {} bytes",
            pack.manifest.pack_bytes
        ));
    }
    target.sync_all().map_err(failed)?;
    drop(target);
    std::fs::rename(&temporary, dir.join(pack_file_name(sequence))).map_err(failed)?;
    Ok(PackMeta {
        sequence,
        bytes: written,
        sha256: hex::encode(hasher.finalize()),
        pack_checksum: pack.manifest.pack_checksum.clone(),
        object_count: pack.manifest.object_count,
    })
}

/// Resolves once `shutdown` is set.
async fn shut(shutdown: &mut watch::Receiver<bool>) {
    if shutdown.wait_for(|stopped| *stopped).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Wait until the build has its first pack or is done; a refusal before any
/// pack is the request's refusal.
async fn first_step(
    progress: &mut watch::Receiver<BuildProgress>,
) -> Result<(), ObjectFetchFailure> {
    let current = progress
        .wait_for(|progress| !progress.packs.is_empty() || progress.done.is_some())
        .await
        .expect("a build outlives its readers");
    match &current.done {
        Some(Err(failure)) if current.packs.is_empty() => Err(failure.clone()),
        _ => Ok(()),
    }
}

enum Step {
    Pack(PackMeta),
    Done(Result<(), ObjectFetchFailure>, u64),
}

async fn next_step(progress: &mut watch::Receiver<BuildProgress>, sequence: usize) -> Step {
    let current = progress
        .wait_for(|progress| progress.packs.len() > sequence || progress.done.is_some())
        .await
        .expect("a build outlives its readers");
    match current.packs.get(sequence) {
        Some(meta) => Step::Pack(meta.clone()),
        None => Step::Done(
            current.done.clone().expect("waited for completion"),
            current.build_ms,
        ),
    }
}

/// One reader's stream, from Begin to its terminal record.
async fn serve(
    shared: Arc<Shared>,
    reader: Reader,
    fetch: AuthorizedFetch,
    sender: mpsc::Sender<Bytes>,
    mut report: Report,
) {
    let result = stream_records(&shared, &reader.build, &fetch, &sender, &mut report.outcome).await;
    report.outcome.result = result;
    // Every file this stream opened is closed by now.
    drop(reader);
}

async fn stream_records(
    shared: &Shared,
    build: &Arc<Build>,
    fetch: &AuthorizedFetch,
    sender: &mpsc::Sender<Bytes>,
    outcome: &mut StreamOutcome,
) -> StreamResult {
    let mut progress = build.progress.subscribe();
    let mut shutdown = shared.shutdown.subscribe();
    let mut encoder = object_fetch_stream::StreamEncoder::new();
    let shallow = progress.borrow().shallow.clone();
    let opening = encoder
        .open(&fetch.coordinate, &fetch.want_commit, &shallow)
        .expect("the leader bounded the shallow boundary");
    if sender.send(Bytes::from(opening)).await.is_err() {
        return StreamResult::Disconnected;
    }
    let mut sequence = 0usize;
    loop {
        let step = tokio::select! {
            biased;
            () = shut(&mut shutdown) => {
                let _ = sender
                    .send(Bytes::from(object_fetch_stream::StreamEncoder::error(&closed_failure())))
                    .await;
                return StreamResult::Aborted;
            }
            () = sender.closed() => return StreamResult::Disconnected,
            step = next_step(&mut progress, sequence) => step,
        };
        match step {
            Step::Pack(meta) => {
                if let Err(ended) =
                    send_pack(shared, build, &meta, &mut encoder, sender, &mut shutdown).await
                {
                    return ended;
                }
                outcome.packs += 1;
                outcome.objects += meta.object_count;
                outcome.bytes += meta.bytes;
                shared.bytes.fetch_add(meta.bytes, Ordering::Relaxed);
                sequence += 1;
            }
            Step::Done(result, build_ms) => {
                outcome.build_ms = Some(build_ms);
                return match result {
                    Ok(()) => match sender.send(Bytes::from(encoder.end())).await {
                        Ok(()) => StreamResult::Served,
                        Err(_) => StreamResult::Disconnected,
                    },
                    Err(failure) => {
                        let _ = sender
                            .send(Bytes::from(object_fetch_stream::StreamEncoder::error(
                                &failure,
                            )))
                            .await;
                        StreamResult::Refused(failure)
                    }
                };
            }
        }
    }
}

/// Stream one cached pack: verified before it is announced, so a corrupt
/// entry is refused with a clean Error record, and hashed again as it is
/// sent, so one that changes underneath is cut off rather than delivered.
/// Either evicts the entry.
async fn send_pack(
    shared: &Shared,
    build: &Arc<Build>,
    meta: &PackMeta,
    encoder: &mut object_fetch_stream::StreamEncoder,
    sender: &mpsc::Sender<Bytes>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<(), StreamResult> {
    let path = build.dir.join(pack_file_name(meta.sequence));
    let verified = {
        let path = path.clone();
        tokio::task::spawn_blocking(move || sha256_file(&path))
            .await
            .unwrap_or_else(|error| Err(error.to_string()))
    };
    let mismatch = match verified {
        Ok((sha256, bytes)) if sha256 == meta.sha256 && bytes == meta.bytes => None,
        Ok((sha256, bytes)) => Some(format!(
            "cached pack {} is {bytes} bytes hashing to {sha256}, not the {} bytes hashing to {} it was built as",
            meta.sequence, meta.bytes, meta.sha256
        )),
        Err(error) => Some(error),
    };
    if let Some(detail) = mismatch {
        shared.evict(build);
        let failure = integrity_failure(detail);
        let _ = sender
            .send(Bytes::from(object_fetch_stream::StreamEncoder::error(
                &failure,
            )))
            .await;
        return Err(StreamResult::Refused(failure));
    }
    let header = encoder.pack(object_fetch_stream::PackDescriptor {
        byte_count: meta.bytes,
        sha256: meta.sha256.clone(),
        pack_checksum: meta.pack_checksum.clone(),
        object_count: meta.object_count,
    });
    if sender.send(Bytes::from(header)).await.is_err() {
        return Err(StreamResult::Disconnected);
    }
    // From here a failure cannot be framed; the stream is cut short, which
    // the requester's decoder refuses.
    let cut = |detail: String| {
        shared.evict(build);
        StreamResult::Refused(integrity_failure(detail))
    };
    let mut file = tokio::fs::File::open(&path)
        .await
        .map_err(|error| cut(format!("reading cached pack {}: {error}", meta.sequence)))?;
    let mut hasher = Sha256::new();
    let mut sent = 0u64;
    loop {
        let mut chunk = vec![0u8; FETCH_STREAM_CHUNK_BYTES];
        let read = file
            .read(&mut chunk)
            .await
            .map_err(|error| cut(format!("reading cached pack {}: {error}", meta.sequence)))?;
        if read == 0 {
            break;
        }
        if sent + read as u64 > meta.bytes {
            return Err(cut(format!(
                "cached pack {} grew past its {} bytes while it was sent",
                meta.sequence, meta.bytes
            )));
        }
        chunk.truncate(read);
        hasher.update(&chunk);
        sent += read as u64;
        tokio::select! {
            biased;
            () = shut(shutdown) => return Err(StreamResult::Aborted),
            delivered = sender.send(Bytes::from(chunk)) => {
                if delivered.is_err() {
                    return Err(StreamResult::Disconnected);
                }
            }
        }
    }
    if sent != meta.bytes || hex::encode(hasher.finalize()) != meta.sha256 {
        return Err(cut(format!(
            "cached pack {} changed while it was sent",
            meta.sequence
        )));
    }
    Ok(())
}
