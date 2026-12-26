use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use cairn_domain::decision::SegmentSource;
use sha2::{Digest, Sha256};

use crate::interface::complete::{Complete, CompletionCall, CompletionError, CompletionWire};
use crate::wire::decisions::http::DecisionsEndpoint;
use crate::wire::systemone::segments::{
    SegmentCheckReply, SegmentCheckRequest, SegmentReply, SegmentRequest,
};

const MAX_ENTRIES: usize = 4096;
const MAX_MODELS: usize = 32;
const MAX_PERSISTED_BYTES: usize = 4 * 1024 * 1024;
const CONFIRMATION_WINDOW: Duration = Duration::from_secs(30);
const PACKER_COOLDOWN: Duration = Duration::from_secs(30);
const PACKER_CHECK_TIMEOUT: Duration = Duration::from_secs(5);
const TEMP_PREFIX: &str = ".segment-ids-";

pub type Timeout<'a> = dyn Fn() -> Result<Duration, CompletionError> + Sync + 'a;

#[derive(Debug, Clone, Copy)]
pub struct SegmentTarget<'a> {
    pub endpoint: &'a DecisionsEndpoint,
    pub packers: &'a [DecisionsEndpoint],
    pub model: &'a str,
    pub codec: Option<&'a str>,
    pub frame: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct Key {
    url: [u8; 32],
    model: String,
    codec: Option<String>,
    frame: Option<String>,
    path: [u8; 32],
    content: [u8; 32],
}

#[derive(Debug)]
pub struct SegmentIds {
    directory: Option<PathBuf>,
    confirmation_window: Duration,
    // WHY: `persisting` is always taken before `state`, never while holding it.
    persisting: Mutex<()>,
    state: Mutex<Cache>,
    unreachable_packers: Mutex<HashMap<String, Instant>>,
}

impl Default for SegmentIds {
    fn default() -> Self {
        Self {
            directory: None,
            confirmation_window: CONFIRMATION_WINDOW,
            persisting: Mutex::default(),
            state: Mutex::default(),
            unreachable_packers: Mutex::default(),
        }
    }
}

#[derive(Debug, Default)]
struct Cache {
    models: HashMap<String, ModelIds>,
    builds: HashMap<Key, Arc<Build>>,
    engine_builds: HashMap<Key, Arc<Build>>,
    writing: Option<String>,
    clock: u64,
    disk_ready: bool,
}

#[derive(Debug, Default)]
struct ModelIds {
    admitted: u64,
    ids: HashMap<Arc<Key>, Entry>,
    order: BTreeMap<u64, Arc<Key>>,
    used: u64,
    unsaved_change: Option<u64>,
}

#[derive(Debug)]
struct Entry {
    id: String,
    used: u64,
    settled: u64,
    confirmed_at: Option<Instant>,
    on_engine: bool,
}

struct Snapshot {
    admitted: u64,
    changed: u64,
    newest_first: Vec<(Arc<Key>, String)>,
}

#[derive(Debug, Default)]
struct Build {
    outcome: Mutex<BuildOutcome>,
    settled: Condvar,
}

#[derive(Debug, Default)]
enum BuildOutcome {
    #[default]
    Running,
    Built(String),
    Failed,
}

impl Build {
    fn wait(&self, timeout: Duration) -> Result<Option<String>, CompletionError> {
        let outcome = self.outcome.lock().unwrap_or_else(|e| e.into_inner());
        let (outcome, _) = self
            .settled
            .wait_timeout_while(outcome, timeout, |outcome| {
                matches!(outcome, BuildOutcome::Running)
            })
            .unwrap_or_else(|e| e.into_inner());
        match &*outcome {
            BuildOutcome::Running => Err(CompletionError::Timeout),
            BuildOutcome::Built(id) => Ok(Some(id.clone())),
            BuildOutcome::Failed => Ok(None),
        }
    }
}

struct BuildLead<'a> {
    ids: &'a SegmentIds,
    key: &'a Key,
    build: Arc<Build>,
    engine_only: bool,
    built: Option<(String, bool)>,
}

impl BuildLead<'_> {
    fn finish(mut self, id: String, on_engine: bool) {
        self.built = Some((id, on_engine));
    }
}

impl Drop for BuildLead<'_> {
    fn drop(&mut self) {
        let built = self.built.take();
        let mut state = self.ids.state();
        // WHY: an eviction reported during the build removes this slot, because the build
        // may predate the eviction; its ID must then not be cached as confirmed.
        let current = state
            .slots(self.engine_only)
            .get(self.key)
            .is_some_and(|build| Arc::ptr_eq(build, &self.build));
        if current {
            state.slots(self.engine_only).remove(self.key);
            if let Some((id, on_engine)) = &built {
                state.put(
                    self.key.clone(),
                    id.clone(),
                    *on_engine,
                    self.ids.directory.as_deref(),
                );
            }
        }
        drop(state);
        *self.build.outcome.lock().unwrap_or_else(|e| e.into_inner()) = match built {
            Some((id, _)) => BuildOutcome::Built(id),
            None => BuildOutcome::Failed,
        };
        self.build.settled.notify_all();
    }
}

enum Claim<'a> {
    Fresh(String),
    Lead(BuildLead<'a>),
    Join(Arc<Build>),
}

impl ModelIds {
    fn get(&mut self, key: &Key, tick: u64) -> Option<&mut Entry> {
        let (stored, entry) = self.ids.get_key_value(key)?;
        let stored = Arc::clone(stored);
        self.order.remove(&entry.used);
        self.order.insert(tick, Arc::clone(&stored));
        self.used = tick;
        let entry = self.ids.get_mut(&stored).expect("key is indexed");
        entry.used = tick;
        Some(entry)
    }

    fn put(
        &mut self,
        key: Key,
        id: String,
        tick: u64,
        confirmed_at: Option<Instant>,
        on_engine: bool,
    ) {
        let key = Arc::new(key);
        let entry = Entry {
            id,
            used: tick,
            settled: tick,
            confirmed_at,
            on_engine,
        };
        if let Some(previous) = self.ids.insert(Arc::clone(&key), entry) {
            self.order.remove(&previous.used);
        }
        self.order.insert(tick, key);
        if self.ids.len() > MAX_ENTRIES {
            let (_, oldest) = self.order.pop_first().expect("entry limit exceeded");
            self.ids.remove(&oldest);
        }
        self.used = tick;
        self.unsaved_change = Some(tick);
    }

    fn answers(&self, key: &Key, id: &str, asked: u64) -> bool {
        self.ids
            .get(key)
            .is_some_and(|entry| entry.id == id && entry.settled < asked)
    }

    fn remove(&mut self, key: &Key, tick: u64) {
        if let Some(entry) = self.ids.remove(key) {
            self.order.remove(&entry.used);
            self.unsaved_change = Some(tick);
        }
    }

    fn read(&mut self, path: &Path, model: &str, clock: &mut u64) {
        let Ok(file) = fs::File::open(path) else {
            return;
        };
        let mut bytes = Vec::new();
        if file
            .take(MAX_PERSISTED_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .is_err()
            || bytes.len() > MAX_PERSISTED_BYTES
        {
            return;
        }
        let Ok(entries) = serde_json::from_slice::<Vec<(Key, String)>>(&bytes) else {
            return;
        };
        if entries.len() > MAX_ENTRIES || entries.iter().any(|(key, _)| key.model != model) {
            return;
        }
        for (key, id) in entries {
            *clock += 1;
            self.put(key, id, *clock, None, false);
        }
        self.unsaved_change = None;
    }

    fn snapshot(&self) -> Option<Snapshot> {
        Some(Snapshot {
            admitted: self.admitted,
            changed: self.unsaved_change?,
            newest_first: self
                .order
                .values()
                .rev()
                .map(|key| (Arc::clone(key), self.ids[key].id.clone()))
                .collect(),
        })
    }
}

impl Snapshot {
    fn write(&self, path: &Path, directory: &Path) -> io::Result<()> {
        let mut newest_first = Vec::new();
        let mut size = 2;
        for (key, id) in &self.newest_first {
            let bytes = serde_json::to_vec(&(key.as_ref(), id))?;
            let entry_size = bytes.len() + usize::from(!newest_first.is_empty());
            if bytes.len() > MAX_PERSISTED_BYTES - 2 {
                continue;
            }
            if size + entry_size > MAX_PERSISTED_BYTES {
                break;
            }
            size += entry_size;
            newest_first.push(bytes);
        }
        let mut temp = tempfile::Builder::new()
            .prefix(TEMP_PREFIX)
            .tempfile_in(directory)?;
        let mut file = BufWriter::new(temp.as_file_mut());
        file.write_all(b"[")?;
        for (i, bytes) in newest_first.iter().rev().enumerate() {
            if i > 0 {
                file.write_all(b",")?;
            }
            file.write_all(bytes)?;
        }
        file.write_all(b"]")?;
        file.into_inner().map_err(|error| error.into_error())?;
        temp.persist(path)?;
        Ok(())
    }
}

fn model_path(directory: &Path, model: &str) -> PathBuf {
    directory.join(format!("{}.json", hex::encode(Sha256::digest(model))))
}

fn remove_file(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn prune(
    directory: &Path,
    keep: usize,
    cleanup_temps: bool,
    resident: &HashSet<PathBuf>,
) -> io::Result<()> {
    let mut newest = BTreeSet::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let path = entry.path();
        if cleanup_temps && name.starts_with(TEMP_PREFIX) {
            remove_file(&path)?;
            continue;
        }
        if !name.strip_suffix(".json").is_some_and(|stem| {
            stem.len() == 64
                && stem
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        }) {
            continue;
        }
        let modified = entry
            .metadata()?
            .modified()
            .unwrap_or(SystemTime::UNIX_EPOCH);
        newest.insert((resident.contains(&path), modified, path));
        if newest.len() > keep {
            let (_, _, oldest) = newest.pop_first().expect("file limit exceeded");
            remove_file(&oldest)?;
        }
    }
    Ok(())
}

impl Cache {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn slots(&mut self, engine_only: bool) -> &mut HashMap<Key, Arc<Build>> {
        if engine_only {
            &mut self.engine_builds
        } else {
            &mut self.builds
        }
    }

    fn put(&mut self, key: Key, id: String, on_engine: bool, directory: Option<&Path>) {
        self.admit(&key.model, directory);
        let tick = self.tick();
        self.models
            .get_mut(&key.model)
            .expect("model is admitted")
            .put(key, id, tick, Some(Instant::now()), on_engine);
    }

    fn admit(&mut self, model: &str, directory: Option<&Path>) {
        if self.models.contains_key(model) {
            return;
        }
        if self.models.len() == MAX_MODELS {
            let (oldest, _) = self
                .models
                .iter()
                .min_by_key(|(_, ids)| ids.used)
                .expect("model limit reached");
            if let Some(directory) = directory {
                let _ = remove_file(&model_path(directory, oldest));
            }
            let oldest = oldest.clone();
            self.models.remove(&oldest);
        }
        let tick = self.tick();
        let mut bucket = ModelIds {
            admitted: tick,
            used: tick,
            ..ModelIds::default()
        };
        // WHY: a model admitted while its file is being written was evicted after that
        // snapshot was taken, so whatever the file holds is obsolete.
        if self.disk_ready && self.writing.as_deref() != Some(model) {
            if let Some(directory) = directory {
                bucket.read(&model_path(directory, model), model, &mut self.clock);
            }
        }
        self.models.insert(model.to_owned(), bucket);
    }

    fn prepare_disk(&mut self, directory: &Path) -> io::Result<()> {
        if !self.disk_ready {
            fs::create_dir_all(directory)?;
            prune(directory, MAX_MODELS, true, &HashSet::new())?;
            self.disk_ready = true;
        }
        Ok(())
    }
}

fn key(target: SegmentTarget<'_>, source: &SegmentSource) -> Key {
    Key {
        url: Sha256::digest(target.endpoint.url.as_bytes()).into(),
        model: target.model.to_string(),
        codec: target.codec.map(str::to_string),
        frame: target.frame.map(str::to_string),
        path: Sha256::digest(source.path.as_bytes()).into(),
        content: Sha256::digest(source.content.as_bytes()).into(),
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentStats {
    pub checked_hits: usize,
    pub server_hits: usize,
    pub built: usize,
}

impl SegmentStats {
    pub fn add(&mut self, other: Self) {
        self.checked_hits += other.checked_hits;
        self.server_hits += other.server_hits;
        self.built += other.built;
    }
}

impl SegmentIds {
    pub fn with_directory(directory: PathBuf) -> Self {
        Self {
            directory: Some(directory),
            ..Self::default()
        }
    }

    pub fn restore(&self, model: &str) -> io::Result<()> {
        let Some(directory) = self.directory.as_deref() else {
            return Ok(());
        };
        let mut state = self.state();
        state.prepare_disk(directory)?;
        state.admit(model, Some(directory));
        let tick = state.tick();
        state.models.get_mut(model).expect("model is admitted").used = tick;
        Ok(())
    }

    pub fn persist(&self, model: &str) -> io::Result<()> {
        let Some(directory) = self.directory.as_deref() else {
            return Ok(());
        };
        let unsaved = |ids: &ModelIds| ids.unsaved_change.is_some();
        if !self.state().models.get(model).is_some_and(unsaved) {
            return Ok(());
        }
        let _persisting = self.persisting.lock().unwrap_or_else(|e| e.into_inner());
        let path = model_path(directory, model);
        let Some(snapshot) = self.snapshot(model, directory, &path)? else {
            return Ok(());
        };
        let written = snapshot.write(&path, directory);
        self.settle(model, &snapshot, &path, written)
    }

    fn snapshot(&self, model: &str, directory: &Path, path: &Path) -> io::Result<Option<Snapshot>> {
        let mut state = self.state();
        let Some(snapshot) = state.models.get(model).and_then(ModelIds::snapshot) else {
            return Ok(None);
        };
        state.prepare_disk(directory)?;
        if !path.try_exists()? {
            let resident = state
                .models
                .keys()
                .map(|model| model_path(directory, model))
                .collect();
            prune(directory, MAX_MODELS - 1, false, &resident)?;
        }
        state.writing = Some(model.to_owned());
        Ok(Some(snapshot))
    }

    fn settle(
        &self,
        model: &str,
        snapshot: &Snapshot,
        path: &Path,
        written: io::Result<()>,
    ) -> io::Result<()> {
        let mut state = self.state();
        state.writing = None;
        written?;
        let Some(ids) = state
            .models
            .get_mut(model)
            .filter(|ids| ids.admitted == snapshot.admitted)
        else {
            return remove_file(path);
        };
        if ids.unsaved_change == Some(snapshot.changed) {
            ids.unsaved_change = None;
        }
        Ok(())
    }

    fn state(&self) -> MutexGuard<'_, Cache> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn is_reachable(&self, packer: &DecisionsEndpoint) -> bool {
        lock(&self.unreachable_packers)
            .get(&packer.url)
            .is_none_or(|at| at.elapsed() >= PACKER_COOLDOWN)
    }

    fn packer_failed(&self, packer: &DecisionsEndpoint, error: &CompletionError) {
        log::debug!("{} failed: {error}", packer.provider_name);
        if matches!(error, CompletionError::Unreachable(_)) {
            let mut unreachable = lock(&self.unreachable_packers);
            unreachable.retain(|_, at| at.elapsed() < PACKER_COOLDOWN);
            unreachable.insert(packer.url.clone(), Instant::now());
        }
    }

    fn is_fresh(&self, entry: &Entry, engine_only: bool) -> bool {
        (entry.on_engine || !engine_only)
            && entry
                .confirmed_at
                .is_some_and(|at| at.elapsed() < self.confirmation_window)
    }

    fn cached_for(&self, key: &Key, engine_only: bool) -> Option<(String, bool)> {
        let mut state = self.state();
        let tick = state.tick();
        let entry = state.models.get_mut(&key.model)?.get(key, tick)?;
        Some((entry.id.clone(), self.is_fresh(entry, engine_only)))
    }

    fn claim<'a>(&'a self, key: &'a Key, engine_only: bool) -> Claim<'a> {
        let mut state = self.state();
        let tick = state.tick();
        if let Some(entry) = state
            .models
            .get_mut(&key.model)
            .and_then(|ids| ids.get(key, tick))
            .filter(|entry| self.is_fresh(entry, engine_only))
        {
            return Claim::Fresh(entry.id.clone());
        }
        let shared = state.engine_builds.get(key);
        let shared = shared.or_else(|| state.builds.get(key).filter(|_| !engine_only));
        if let Some(build) = shared {
            return Claim::Join(Arc::clone(build));
        }
        let build = Arc::<Build>::default();
        state
            .slots(engine_only)
            .insert(key.clone(), Arc::clone(&build));
        Claim::Lead(BuildLead {
            ids: self,
            key,
            build,
            engine_only,
            built: None,
        })
    }

    fn tick(&self) -> u64 {
        self.state().tick()
    }

    fn confirmed(&self, key: &Key, id: &str, asked: u64, on_engine: bool) {
        let mut state = self.state();
        let tick = state.tick();
        let Some(ids) = state.models.get_mut(&key.model) else {
            return;
        };
        if ids.answers(key, id, asked) {
            let entry = ids.get(key, tick).expect("key is indexed");
            entry.confirmed_at = Some(Instant::now());
            entry.on_engine = on_engine;
        }
    }

    fn missing(&self, key: &Key, id: &str, asked: u64) {
        let mut state = self.state();
        let tick = state.tick();
        let Some(ids) = state.models.get_mut(&key.model) else {
            return;
        };
        if ids.answers(key, id, asked) {
            ids.remove(key, tick);
        }
    }

    pub fn len(&self) -> usize {
        self.state()
            .models
            .values()
            .map(|model| model.ids.len())
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn invalidate(
        &self,
        target: SegmentTarget<'_>,
        sources: &[SegmentSource],
        missing: &[String],
    ) {
        let mut state = self.state();
        let tick = state.tick();
        for source in sources {
            let key = key(target, source);
            state.builds.remove(&key);
            state.engine_builds.remove(&key);
            let Some(ids) = state.models.get_mut(target.model) else {
                continue;
            };
            let Some(entry) = ids.ids.get_mut(&key) else {
                continue;
            };
            if missing.is_empty() || missing.contains(&entry.id) {
                ids.remove(&key, tick);
            } else {
                // WHY: a server can name only the first segment it found evicted, so the
                // rest of the mount is checked again before the next send.
                entry.confirmed_at = None;
                entry.settled = tick;
            }
        }
    }
}

pub struct SegmentMount<'a> {
    pub target: SegmentTarget<'a>,
    pub sources: &'a [SegmentSource],
    pub ids: &'a SegmentIds,
    pub max_rebuilds: usize,
}

impl SegmentMount<'_> {
    pub fn send<T>(
        &self,
        complete: &dyn Complete,
        timeout: &Timeout<'_>,
        mut observe: impl FnMut(SegmentStats),
        mut evicted: impl FnMut(&crate::wire::systemone::wire::SystemOneUsage),
        mut send: impl FnMut(&[String]) -> Result<T, CompletionError>,
    ) -> Result<T, CompletionError> {
        if self.sources.is_empty() {
            return send(&[]);
        }
        let model = self.target.model;
        if let Err(error) = self.ids.restore(model) {
            log::debug!("could not restore segment cache for {model}: {error}");
        }
        let mut rebuilds = 0;
        let result = (|| loop {
            // WHY: a packer the serving engine cannot fetch from answers every rebuild with the
            // same ID, so the last one takes only what that engine itself holds or builds.
            let last_rebuild = rebuilds > 0 && rebuilds == self.max_rebuilds;
            let builders = if last_rebuild && !self.target.packers.is_empty() {
                Builders::EngineOnly
            } else {
                Builders::PackersThenEngine
            };
            let (built, stats) = ensure(
                complete,
                self.target,
                self.sources,
                self.ids,
                timeout,
                builders,
            )?;
            observe(stats);
            match send(&built) {
                Err(CompletionError::SegmentsMissing { missing, usage }) => {
                    if let Some(usage) = &usage {
                        evicted(usage);
                    }
                    self.ids.invalidate(self.target, self.sources, &missing);
                    if rebuilds == self.max_rebuilds {
                        let named = if missing.is_empty() {
                            "every segment".to_string()
                        } else {
                            format!("segments {}", missing.join(", "))
                        };
                        return Err(CompletionError::Upstream(format!(
                            "{} evicted {named} again after {} rebuilds",
                            self.target.endpoint.provider_name, self.max_rebuilds
                        )));
                    }
                    rebuilds += 1;
                }
                result => return result,
            }
        })();
        if let Err(error) = self.ids.persist(model) {
            log::debug!("could not persist segment cache for {model}: {error}");
        }
        result
    }
}

pub fn ensure_segments(
    complete: &dyn Complete,
    target: SegmentTarget<'_>,
    sources: &[SegmentSource],
    ids: &SegmentIds,
    timeout: &Timeout<'_>,
) -> Result<(Vec<String>, SegmentStats), CompletionError> {
    ensure(
        complete,
        target,
        sources,
        ids,
        timeout,
        Builders::PackersThenEngine,
    )
}

fn ensure(
    complete: &dyn Complete,
    target: SegmentTarget<'_>,
    sources: &[SegmentSource],
    ids: &SegmentIds,
    timeout: &Timeout<'_>,
    builders: Builders,
) -> Result<(Vec<String>, SegmentStats), CompletionError> {
    let packing = Packing::new(complete, target, ids, timeout, builders);
    let keys: Vec<_> = sources.iter().map(|source| key(target, source)).collect();
    let mut held = packing.held_segments(&keys)?;
    let mut stats = SegmentStats {
        checked_hits: held.len(),
        ..SegmentStats::default()
    };
    let (built, packed) = packing.build_missing(sources, &keys, &held, None)?;
    stats.add(packed);
    held.extend(built);
    Ok((keys.iter().map(|key| held[key].clone()).collect(), stats))
}

pub fn warm_segments(
    complete: &dyn Complete,
    target: SegmentTarget<'_>,
    sources: &[SegmentSource],
    ids: &SegmentIds,
    timeout: &Timeout<'_>,
    failed: &(dyn Fn(CompletionError) + Sync),
) {
    let builders = if target.packers.is_empty() {
        Builders::PackersThenEngine
    } else {
        Builders::PackersOnly
    };
    let packing = Packing::new(complete, target, ids, timeout, builders);
    let keys: Vec<_> = sources.iter().map(|source| key(target, source)).collect();
    let held = match packing.held_segments(&keys) {
        Ok(held) => held,
        Err(error) => {
            let expired = matches!(error, CompletionError::Timeout);
            failed(error);
            if expired {
                return;
            }
            keys.iter()
                .filter_map(|key| Some((key, ids.cached_for(key, false)?.0)))
                .collect()
        }
    };
    if let Err(error) = packing.build_missing(sources, &keys, &held, Some(failed)) {
        failed(error);
    }
}

fn accounts_for(reply: &SegmentCheckReply, requested: &[String]) -> bool {
    let mut reported: Vec<_> = reply.present.iter().chain(&reply.missing).collect();
    reported.sort_unstable();
    reported.into_iter().eq(requested)
        && reply.hits == reply.present.len() as u64
        && reply.total == requested.len() as u64
}

fn held_by_packers(
    complete: &dyn Complete,
    target: SegmentTarget<'_>,
    requested: &[String],
    ids: &SegmentIds,
    timeout: Duration,
) -> HashSet<String> {
    let check = |packer: &DecisionsEndpoint| {
        let at_packer = SegmentTarget {
            endpoint: packer,
            packers: &[],
            ..target
        };
        match check_segments(
            complete,
            at_packer,
            requested,
            timeout.min(PACKER_CHECK_TIMEOUT),
        ) {
            Ok(reply) if accounts_for(&reply, requested) => reply.present,
            Ok(_) => Vec::new(),
            Err(error) => {
                ids.packer_failed(packer, &error);
                Vec::new()
            }
        }
    };
    let check = &check;
    thread::scope(|scope| {
        let checks: Vec<_> = target
            .packers
            .iter()
            .filter(|packer| ids.is_reachable(packer))
            .map(|packer| scope.spawn(move || check(packer)))
            .collect();
        checks.into_iter().flat_map(joined).collect()
    })
}

fn joined<T>(worker: thread::ScopedJoinHandle<'_, T>) -> T {
    worker
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

fn packer_order(target: SegmentTarget<'_>, key: &Key) -> Vec<usize> {
    let mut identity = Sha256::new();
    for part in [
        Some(key.model.as_str()),
        key.codec.as_deref(),
        key.frame.as_deref(),
    ] {
        identity.update([u8::from(part.is_some())]);
        let part = part.unwrap_or_default();
        identity.update((part.len() as u64).to_le_bytes());
        identity.update(part);
    }
    identity.update(key.path);
    identity.update(key.content);
    let identity = identity.finalize();
    let mut ranked: Vec<([u8; 32], usize)> = target
        .packers
        .iter()
        .enumerate()
        .map(|(index, packer)| {
            let mut score = Sha256::new();
            score.update(&packer.url);
            score.update(identity);
            (score.finalize().into(), index)
        })
        .collect();
    ranked.sort_unstable_by(|a, b| b.cmp(a));
    ranked.into_iter().map(|(_, index)| index).collect()
}

struct Job<'a> {
    source: &'a SegmentSource,
    key: &'a Key,
    packers: Vec<usize>,
}

#[derive(Default)]
struct PackerTurn {
    turn: Mutex<()>,
    dropped: AtomicBool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Builders {
    PackersThenEngine,
    EngineOnly,
    PackersOnly,
}

struct Packing<'a> {
    complete: &'a dyn Complete,
    target: SegmentTarget<'a>,
    ids: &'a SegmentIds,
    timeout: &'a Timeout<'a>,
    builders: Builders,
    warming_timed_out: AtomicBool,
    packers: Vec<PackerTurn>,
    serving: Mutex<()>,
}

type Built<'k> = (Vec<(&'k Key, String)>, SegmentStats);

impl<'a> Packing<'a> {
    fn new(
        complete: &'a dyn Complete,
        target: SegmentTarget<'a>,
        ids: &'a SegmentIds,
        timeout: &'a Timeout<'a>,
        builders: Builders,
    ) -> Self {
        let target = SegmentTarget {
            packers: match builders {
                Builders::EngineOnly => &[],
                Builders::PackersThenEngine | Builders::PackersOnly => target.packers,
            },
            ..target
        };
        Self {
            complete,
            target,
            ids,
            timeout,
            builders,
            warming_timed_out: AtomicBool::new(false),
            packers: target
                .packers
                .iter()
                .map(|_| PackerTurn::default())
                .collect(),
            serving: Mutex::default(),
        }
    }

    fn engine_only(&self) -> bool {
        self.builders == Builders::EngineOnly
    }

    fn held_segments<'k>(
        &self,
        keys: &'k [Key],
    ) -> Result<HashMap<&'k Key, String>, CompletionError> {
        let (complete, target, ids, timeout) = (self.complete, self.target, self.ids, self.timeout);
        let mut held = HashMap::new();
        let mut stale = HashMap::new();
        for key in keys {
            if let Some((id, fresh)) = ids.cached_for(key, self.engine_only()) {
                if fresh { &mut held } else { &mut stale }.insert(key, id);
            }
        }
        if stale.is_empty() {
            return Ok(held);
        }
        let mut requested: Vec<_> = stale.values().cloned().collect();
        requested.sort_unstable();
        requested.dedup();
        let asked = ids.tick();
        let reply = check_segments(complete, target, &requested, timeout()?)?;
        if !accounts_for(&reply, &requested) {
            return Err(CompletionError::InvalidResponse(
                "segment check did not account for each requested ID exactly once".into(),
            ));
        }
        let mut missing = reply.missing;
        if !missing.is_empty() && !target.packers.is_empty() {
            missing.sort_unstable();
            let packed = held_by_packers(complete, target, &missing, ids, timeout()?);
            missing.retain(|id| !packed.contains(id));
        }
        for key in keys {
            let Some(id) = stale.remove(key).or_else(|| held.remove(key)) else {
                continue;
            };
            if missing.contains(&id) {
                ids.missing(key, &id, asked);
                continue;
            }
            if requested.binary_search(&id).is_ok() {
                ids.confirmed(key, &id, asked, reply.present.contains(&id));
            }
            held.insert(key, id);
        }
        Ok(held)
    }

    fn is_available(&self, packer: usize) -> bool {
        !self.packers[packer].dropped.load(Ordering::Relaxed)
            && self.ids.is_reachable(&self.target.packers[packer])
    }

    fn ends_warming(&self, error: &CompletionError) -> bool {
        matches!(error, CompletionError::Timeout)
            || (self.builders == Builders::PackersOnly
                && !(0..self.packers.len()).any(|packer| self.is_available(packer)))
    }

    fn build_missing<'k>(
        &self,
        sources: &'k [SegmentSource],
        keys: &'k [Key],
        held: &HashMap<&Key, String>,
        failed: Option<&(dyn Fn(CompletionError) + Sync)>,
    ) -> Result<Built<'k>, CompletionError> {
        let mut shards = BTreeMap::<Option<usize>, Vec<Job<'k>>>::new();
        let mut queued = HashSet::new();
        for (source, key) in sources.iter().zip(keys) {
            if held.contains_key(key) || !queued.insert(key) {
                continue;
            }
            let packers = packer_order(self.target, key);
            let shard = packers
                .iter()
                .copied()
                .find(|packer| self.is_available(*packer));
            shards.entry(shard).or_default().push(Job {
                source,
                key,
                packers,
            });
        }
        let stopped = Mutex::new(None);
        let work = |shard: Vec<Job<'k>>| {
            let mut built = Vec::with_capacity(shard.len());
            let mut stats = SegmentStats::default();
            for job in shard {
                if lock(&stopped).is_some() {
                    break;
                }
                match (self.build(&job, &mut stats), failed) {
                    (Ok(id), _) => built.push((job.key, id)),
                    (Err(error), Some(failed)) if !self.ends_warming(&error) => failed(error),
                    (Err(error), _) => {
                        lock(&stopped).get_or_insert(error);
                    }
                }
            }
            (built, stats)
        };
        let work = &work;
        let mut shards = shards.into_values();
        let first = shards.next();
        let shards: Vec<Built<'k>> = thread::scope(|scope| {
            let others: Vec<_> = shards
                .map(|shard| scope.spawn(move || work(shard)))
                .collect();
            first
                .map(work)
                .into_iter()
                .chain(others.into_iter().map(joined))
                .collect()
        });
        if let Some(error) = stopped.into_inner().unwrap_or_else(|e| e.into_inner()) {
            return Err(error);
        }
        let mut all = Built::default();
        for (built, stats) in shards {
            all.0.extend(built);
            all.1.add(stats);
        }
        Ok(all)
    }

    // WHY: a worker leads one build at a time and never joins another while leading, so two
    // calls waiting on each other's segments cannot deadlock.
    fn build(&self, job: &Job<'_>, stats: &mut SegmentStats) -> Result<String, CompletionError> {
        let lead = loop {
            let shared = match self.ids.claim(job.key, self.engine_only()) {
                Claim::Fresh(id) => Some(id),
                Claim::Join(build) => build.wait((self.timeout)()?)?,
                Claim::Lead(lead) => break lead,
            };
            if let Some(id) = shared {
                stats.checked_hits += 1;
                return Ok(id);
            }
        };
        let (reply, on_engine) = self.pack(job)?;
        if reply.built {
            stats.built += 1;
        } else {
            stats.server_hits += 1;
        }
        lead.finish(reply.segment.clone(), on_engine);
        Ok(reply.segment)
    }

    fn pack(&self, job: &Job<'_>) -> Result<(SegmentReply, bool), CompletionError> {
        let body = SegmentRequest {
            model: self.target.model.to_string(),
            content: job.source.content.clone(),
            path: job.source.path.clone(),
            codec: self.target.codec.map(str::to_string),
            frame: self.target.frame.map(str::to_string),
        }
        .body();
        let mut last_error = None;
        for &index in &job.packers {
            let state = &self.packers[index];
            let _turn = lock(&state.turn);
            if self.warming_timed_out.load(Ordering::Relaxed) {
                return Err(CompletionError::Timeout);
            }
            if !self.is_available(index) {
                continue;
            }
            let packer = &self.target.packers[index];
            // WHY: a packer that hangs must leave the next one time to answer.
            let timeout = (self.timeout)()? / 4 * 3;
            match self.post(packer, body.clone(), timeout) {
                Ok(reply) => return Ok((reply, false)),
                Err(error) => {
                    self.ids.packer_failed(packer, &error);
                    if self.builders == Builders::PackersOnly
                        && matches!(error, CompletionError::Timeout)
                    {
                        self.warming_timed_out.store(true, Ordering::Relaxed);
                        return Err(error);
                    }
                    if matches!(
                        error,
                        CompletionError::Timeout | CompletionError::Unreachable(_)
                    ) {
                        state.dropped.store(true, Ordering::Relaxed);
                    }
                    last_error = Some(error);
                }
            }
        }
        if self.builders == Builders::PackersOnly {
            return Err(last_error.unwrap_or_else(|| {
                CompletionError::Unreachable("no segment packer is available".into())
            }));
        }
        let _turn = lock(&self.serving);
        let reply = self.post(self.target.endpoint, body, (self.timeout)()?)?;
        Ok((reply, true))
    }

    fn post(
        &self,
        endpoint: &DecisionsEndpoint,
        body: serde_json::Value,
        timeout: Duration,
    ) -> Result<SegmentReply, CompletionError> {
        self.complete
            .complete(CompletionCall::whole(
                CompletionWire::Segments(endpoint),
                body,
                timeout,
            ))?
            .into_segment()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn check_segments(
    complete: &dyn Complete,
    target: SegmentTarget<'_>,
    segments: &[String],
    timeout: Duration,
) -> Result<SegmentCheckReply, CompletionError> {
    let request = SegmentCheckRequest {
        model: target.model.to_string(),
        segments: segments.to_vec(),
        frame: target.frame.map(str::to_string),
    };
    complete
        .complete(CompletionCall::whole(
            CompletionWire::SegmentCheck(target.endpoint),
            request.body(),
            timeout,
        ))?
        .into_segment_check()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::interface::complete::CompletionReply;
    use serde_json::json;
    use std::sync::mpsc;

    const LONG: Duration = Duration::from_secs(20);

    impl SegmentIds {
        pub(in crate::decide) fn with_confirmation_window(mut self, window: Duration) -> Self {
            self.confirmation_window = window;
            self
        }

        fn cached(&self, key: &Key) -> Option<(String, bool)> {
            self.cached_for(key, false)
        }

        fn get(&self, key: &Key) -> Option<String> {
            self.cached(key).map(|(id, _)| id)
        }

        fn put(&self, key: Key, id: String) {
            self.state().put(key, id, true, self.directory.as_deref());
        }
    }

    fn endpoint() -> DecisionsEndpoint {
        DecisionsEndpoint {
            provider_name: "test".into(),
            backend_key: "test".into(),
            url: "http://localhost:9/v1/systemone".into(),
            headers: Vec::new(),
            context_limits: None,
            connect_timeout: None,
            extras: Default::default(),
            withdrawal: None,
        }
    }

    fn target(endpoint: &DecisionsEndpoint) -> SegmentTarget<'_> {
        SegmentTarget {
            endpoint,
            packers: &[],
            model: "a",
            codec: None,
            frame: None,
        }
    }

    fn files(names: &[&str]) -> Vec<SegmentSource> {
        names
            .iter()
            .map(|name| SegmentSource {
                path: (*name).into(),
                content: (*name).into(),
            })
            .collect()
    }

    struct Server<F>(Mutex<Vec<String>>, F);

    impl<F: Fn(usize) -> Result<(), CompletionError> + Send + Sync> Complete for Server<F> {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let CompletionWire::Segments(_) = call.wire else {
                panic!("only builds are expected");
            };
            let path = call.body["path"].as_str().unwrap().to_string();
            let index = {
                let mut builds = self.0.lock().unwrap();
                builds.push(path.clone());
                builds.len() - 1
            };
            (self.1)(index)?;
            Ok(CompletionReply::Segment(
                serde_json::from_value(json!({"segment": path, "built": true})).unwrap(),
            ))
        }
    }

    fn wait_for_joiners(ids: &SegmentIds, key: &Key, joiners: usize) {
        let deadline = Instant::now() + LONG;
        let held_by_slot_and_leader = 2;
        while ids.state().builds.get(key).map_or(0, Arc::strong_count)
            < joiners + held_by_slot_and_leader
        {
            assert!(Instant::now() < deadline, "callers never joined the build");
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn concurrent_cold_callers_share_one_build_per_key() {
        let endpoint = endpoint();
        let target = target(&endpoint);
        let sources = files(&["a.rs", "b.rs"]);
        let ids = SegmentIds::default();
        let first = key(target, &sources[0]);
        let server = Server(Mutex::default(), |index| {
            if index == 0 {
                wait_for_joiners(&ids, &first, 3);
            }
            Ok(())
        });
        let mut total = SegmentStats::default();
        thread::scope(|scope| {
            let callers: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| ensure_segments(&server, target, &sources, &ids, &|| Ok(LONG)))
                })
                .collect();
            for caller in callers {
                let (built, stats) = caller.join().unwrap().unwrap();
                assert_eq!(built, ["a.rs", "b.rs"]);
                total.add(stats);
            }
        });
        assert_eq!(*server.0.lock().unwrap(), ["a.rs", "b.rs"]);
        assert_eq!((total.built, total.checked_hits), (2, 6));
        assert!(ids.state().builds.is_empty());
    }

    #[test]
    fn a_waiter_takes_over_when_the_leader_fails_or_panics() {
        for panics in [false, true] {
            let endpoint = endpoint();
            let target = target(&endpoint);
            let sources = files(&["a.rs"]);
            let ids = SegmentIds::default();
            let only = key(target, &sources[0]);
            let server = Server(Mutex::default(), |index| {
                if index > 0 {
                    return Ok(());
                }
                wait_for_joiners(&ids, &only, 2);
                assert!(!panics, "the leader panics");
                Err(CompletionError::Timeout)
            });
            let outcomes: Vec<_> = thread::scope(|scope| {
                let callers: Vec<_> = (0..3)
                    .map(|_| {
                        scope.spawn(|| {
                            ensure_segments(&server, target, &sources, &ids, &|| Ok(LONG))
                        })
                    })
                    .collect();
                callers.into_iter().map(|caller| caller.join()).collect()
            });
            let served = outcomes
                .iter()
                .filter(|outcome| matches!(outcome, Ok(Ok(_))))
                .count();
            assert_eq!(served, 2);
            assert_eq!(
                outcomes.iter().filter(|o| o.is_err()).count(),
                panics as usize
            );
            assert_eq!(server.0.lock().unwrap().len(), 2);
            assert!(ids.state().builds.is_empty());
        }
    }

    #[test]
    fn a_waiter_stops_at_its_own_deadline_and_the_leader_continues() {
        let endpoint = endpoint();
        let target = target(&endpoint);
        let sources = files(&["a.rs"]);
        let ids = SegmentIds::default();
        let (started, leading) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let (started, released) = (Mutex::new(started), Mutex::new(released));
        let server = Server(Mutex::default(), |_| {
            started.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv_timeout(LONG).unwrap();
            Ok(())
        });
        thread::scope(|scope| {
            let leader =
                scope.spawn(|| ensure_segments(&server, target, &sources, &ids, &|| Ok(LONG)));
            leading.recv_timeout(LONG).unwrap();
            let waiter = ensure_segments(&server, target, &sources, &ids, &|| {
                Ok(Duration::from_millis(20))
            });
            release.send(()).unwrap();
            assert!(matches!(waiter, Err(CompletionError::Timeout)));
            assert_eq!(leader.join().unwrap().unwrap().1.built, 1);
        });
        assert_eq!(server.0.lock().unwrap().len(), 1);
        assert_eq!(ids.len(), 1);
    }

    #[test]
    fn warm_hits_leave_the_file_alone_and_changes_reach_it() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentIds::with_directory(dir.path().into());
        let endpoint = endpoint();
        let target = target(&endpoint);
        let sources = files(&["a.rs", "b.rs"]);
        let [a, b] = [0, 1].map(|index| key(target, &sources[index]));
        cache.put(a.clone(), "a".into());
        cache.put(b.clone(), "b".into());
        cache.persist("a").unwrap();
        let path = model_path(dir.path(), "a");
        fs::remove_file(&path).unwrap();
        cache.get(&a);
        cache.confirmed(&b, "b", cache.tick(), true);
        assert!(matches!(cache.claim(&a, false), Claim::Fresh(_)));
        cache.persist("a").unwrap();
        assert!(!path.exists(), "a hit does not write");

        cache.invalidate(target, &sources, &["a".into()]);
        cache.persist("a").unwrap();
        let restored = SegmentIds::with_directory(dir.path().into());
        restored.restore("a").unwrap();
        assert_eq!(restored.get(&a), None);
        assert_eq!(restored.cached(&b), Some(("b".into(), false)));
    }

    #[test]
    fn a_change_during_a_write_is_saved_by_the_next_persist() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentIds::with_directory(dir.path().into());
        let path = model_path(dir.path(), "m");
        cache.put(entry("m", 0), "first".into());
        let snapshot = cache.snapshot("m", dir.path(), &path).unwrap().unwrap();
        cache.put(entry("m", 1), "second".into());
        let written = snapshot.write(&path, dir.path());
        cache.settle("m", &snapshot, &path, written).unwrap();
        cache.persist("m").unwrap();
        let restored = SegmentIds::with_directory(dir.path().into());
        restored.restore("m").unwrap();
        assert_eq!(restored.len(), 2);
    }

    struct Checker<F>(F);

    impl<F: Fn() -> SegmentCheckReply + Send + Sync> Complete for Checker<F> {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let CompletionWire::SegmentCheck(_) = call.wire else {
                panic!("only a check is expected");
            };
            Ok(CompletionReply::SegmentCheck((self.0)()))
        }
    }

    #[test]
    fn engine_only_recovery_takes_neither_a_packers_running_build_nor_its_result() {
        struct Servers {
            asked: Mutex<Vec<&'static str>>,
            packing: Mutex<mpsc::Sender<()>>,
            release: Mutex<mpsc::Receiver<()>>,
        }
        impl Complete for Servers {
            fn complete(
                &self,
                call: CompletionCall<'_>,
            ) -> Result<CompletionReply, CompletionError> {
                let segment = || {
                    CompletionReply::Segment(
                        serde_json::from_value(json!({"segment": "a", "built": true})).unwrap(),
                    )
                };
                match call.wire {
                    CompletionWire::Segments(server) if server.provider_name == "packer" => {
                        self.asked.lock().unwrap().push("packer build");
                        self.packing.lock().unwrap().send(()).unwrap();
                        self.release.lock().unwrap().recv_timeout(LONG).unwrap();
                        Ok(segment())
                    }
                    CompletionWire::Segments(_) => {
                        self.asked.lock().unwrap().push("engine build");
                        Ok(segment())
                    }
                    CompletionWire::SegmentCheck(server) => {
                        assert_eq!(server.provider_name, "test");
                        self.asked.lock().unwrap().push("engine check");
                        Ok(CompletionReply::SegmentCheck(SegmentCheckReply {
                            present: vec!["a".into()],
                            missing: Vec::new(),
                            hits: 1,
                            total: 1,
                        }))
                    }
                    _ => panic!("only segment requests are expected"),
                }
            }
        }
        let engine = endpoint();
        let packers = [DecisionsEndpoint {
            provider_name: "packer".into(),
            url: "http://localhost:10/v1/systemone".into(),
            ..endpoint()
        }];
        let target = SegmentTarget {
            packers: &packers,
            ..target(&engine)
        };
        let sources = files(&["a.rs"]);
        let ids = SegmentIds::default();
        let (packing, started) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let servers = Servers {
            asked: Mutex::default(),
            packing: Mutex::new(packing),
            release: Mutex::new(released),
        };
        let recover = || {
            ensure(
                &servers,
                target,
                &sources,
                &ids,
                &|| Ok(LONG),
                Builders::EngineOnly,
            )
            .unwrap()
            .0
        };
        ids.put(key(target, &sources[0]), "a".into());
        ids.invalidate(target, &sources, &["a".into()]);
        thread::scope(|scope| {
            let other =
                scope.spawn(|| ensure_segments(&servers, target, &sources, &ids, &|| Ok(LONG)));
            started.recv_timeout(LONG).unwrap();
            assert_eq!(recover(), ["a"]);
            assert_eq!(
                *servers.asked.lock().unwrap(),
                ["packer build", "engine build"],
                "the running packer build is not joined"
            );
            release.send(()).unwrap();
            other.join().unwrap().unwrap();
        });
        recover();
        assert_eq!(
            servers.asked.lock().unwrap().last(),
            Some(&"engine check"),
            "a packer's fresh ID is checked on the engine"
        );
        recover();
        assert_eq!(servers.asked.lock().unwrap().len(), 3);
        assert!(ids.state().engine_builds.is_empty() && ids.state().builds.is_empty());
    }

    #[test]
    fn a_check_that_predates_an_eviction_does_not_confirm() {
        let endpoint = endpoint();
        let target = target(&endpoint);
        let sources = files(&["a.rs", "b.rs"]);
        let ids = SegmentIds::default();
        let [a, b] = [0, 1].map(|index| key(target, &sources[index]));
        for (key, id) in [(&a, "a"), (&b, "b")] {
            ids.put(key.clone(), id.into());
        }
        ids.invalidate(target, &sources, &["other".into()]);
        let (started, checking) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let (started, released) = (Mutex::new(started), Mutex::new(released));
        let checker = Checker(|| {
            started.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv_timeout(LONG).unwrap();
            SegmentCheckReply {
                present: vec!["a".into(), "b".into()],
                missing: Vec::new(),
                hits: 2,
                total: 2,
            }
        });
        thread::scope(|scope| {
            let check =
                scope.spawn(|| ensure_segments(&checker, target, &sources, &ids, &|| Ok(LONG)));
            checking.recv_timeout(LONG).unwrap();
            ids.invalidate(target, &sources, &["a".into()]);
            release.send(()).unwrap();
            check.join().unwrap().unwrap();
        });
        assert_eq!(ids.get(&a), None);
        assert_eq!(ids.cached(&b), Some(("b".into(), false)));
        ids.confirmed(&b, "b", ids.tick(), true);
        assert_eq!(ids.cached(&b), Some(("b".into(), true)));
    }

    #[test]
    fn a_late_missing_reply_keeps_a_segment_rebuilt_since_it_was_asked() {
        let endpoint = endpoint();
        let target = target(&endpoint);
        let sources = files(&["a.rs"]);
        let ids = SegmentIds::default();
        let a = key(target, &sources[0]);
        ids.put(a.clone(), "a".into());
        ids.invalidate(target, &sources, &["other".into()]);
        let checker = Checker(|| {
            ids.put(a.clone(), "a".into());
            SegmentCheckReply {
                present: Vec::new(),
                missing: vec!["a".into()],
                hits: 0,
                total: 1,
            }
        });
        let (mounted, stats) =
            ensure_segments(&checker, target, &sources, &ids, &|| Ok(LONG)).unwrap();
        assert_eq!(mounted, ["a"]);
        assert_eq!((stats.checked_hits, stats.built), (1, 0));
    }

    #[test]
    fn a_build_that_predates_an_eviction_is_not_cached() {
        let endpoint = endpoint();
        let target = target(&endpoint);
        let sources = files(&["a.rs"]);
        let ids = SegmentIds::default();
        let server = Server(Mutex::default(), |index| {
            if index == 0 {
                ids.invalidate(target, &sources, &["a.rs".into()]);
            }
            Ok(())
        });
        for cached in [0, 1] {
            ensure_segments(&server, target, &sources, &ids, &|| Ok(LONG)).unwrap();
            assert_eq!(ids.len(), cached);
            assert!(ids.state().builds.is_empty());
        }
    }

    #[test]
    fn a_model_readmitted_during_its_write_does_not_regain_its_old_entries() {
        for renamed_first in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let cache = SegmentIds::with_directory(dir.path().into());
            let path = model_path(dir.path(), "m");
            cache.put(entry("m", 0), "old".into());
            let snapshot = cache.snapshot("m", dir.path(), &path).unwrap().unwrap();
            for i in 0..MAX_MODELS {
                cache.restore(&format!("other-{i}")).unwrap();
            }
            let written = if renamed_first {
                let written = snapshot.write(&path, dir.path());
                assert!(path.exists());
                cache.restore("m").unwrap();
                written
            } else {
                cache.restore("m").unwrap();
                snapshot.write(&path, dir.path())
            };
            assert_eq!(cache.get(&entry("m", 0)), None);
            cache.settle("m", &snapshot, &path, written).unwrap();
            assert!(!path.exists());

            cache.put(entry("m", 1), "new".into());
            cache.persist("m").unwrap();
            let restored = SegmentIds::with_directory(dir.path().into());
            restored.restore("m").unwrap();
            assert_eq!(restored.get(&entry("m", 0)), None);
            assert_eq!(restored.get(&entry("m", 1)).as_deref(), Some("new"));
        }
    }

    #[test]
    fn a_failed_write_keeps_the_change_and_the_model_readable() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentIds::with_directory(dir.path().into());
        let path = model_path(dir.path(), "m");
        cache.put(entry("m", 0), "id".into());
        let snapshot = cache.snapshot("m", dir.path(), &path).unwrap().unwrap();
        let failed = Err(io::Error::other("disk full"));
        assert!(cache.settle("m", &snapshot, &path, failed).is_err());
        assert!(cache.state().writing.is_none());
        cache.persist("m").unwrap();
        assert!(path.exists());
    }

    #[test]
    fn a_model_evicted_during_its_write_leaves_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentIds::with_directory(dir.path().into());
        let path = model_path(dir.path(), "m");
        cache.put(entry("m", 0), "id".into());
        let snapshot = cache.snapshot("m", dir.path(), &path).unwrap().unwrap();
        for i in 0..MAX_MODELS {
            cache.restore(&format!("other-{i}")).unwrap();
        }
        let written = snapshot.write(&path, dir.path());
        cache.settle("m", &snapshot, &path, written).unwrap();
        assert!(!path.exists());
    }

    fn entry(model: &str, index: usize) -> Key {
        Key {
            url: [0; 32],
            model: model.into(),
            codec: None,
            frame: None,
            path: Sha256::digest(index.to_string()).into(),
            content: [1; 32],
        }
    }

    #[test]
    fn an_entry_lookup_or_confirmed_hit_protects_only_that_entry() {
        let cache = SegmentIds::default();
        let first = entry("a", 0);
        let second = entry("a", 1);
        let other = entry("b", 0);
        cache.put(other.clone(), "other".into());
        for i in 0..MAX_ENTRIES {
            cache.put(entry("a", i), "id".into());
        }
        assert_eq!(cache.get(&first).as_deref(), Some("id"));
        cache.confirmed(&second, "id", cache.tick(), true);
        cache.confirmed(&entry("a", 2), "stale-id", cache.tick(), true);
        cache.put(entry("a", MAX_ENTRIES), "new".into());
        assert_eq!(cache.get(&entry("a", 2)), None);
        assert_eq!(cache.get(&first).as_deref(), Some("id"));
        assert_eq!(cache.get(&second).as_deref(), Some("id"));
        assert_eq!(cache.get(&other).as_deref(), Some("other"));
        assert_eq!(cache.len(), MAX_ENTRIES + 1);
    }

    #[test]
    fn invalidation_is_scoped_to_matching_sources_ids_and_model() {
        let cache = SegmentIds::default();
        let endpoint = endpoint();
        let target = target(&endpoint);
        let other = SegmentTarget {
            model: "b",
            ..target
        };
        let sources = files(&["a.rs", "b.rs"]);
        let a = key(target, &sources[0]);
        let b = key(target, &sources[1]);
        let other_a = key(other, &sources[0]);
        cache.put(a.clone(), "missing".into());
        cache.put(b.clone(), "present".into());
        cache.put(other_a.clone(), "missing".into());
        cache.invalidate(target, &sources, &["missing".into()]);
        assert_eq!(cache.get(&a), None);
        assert_eq!(cache.get(&b).as_deref(), Some("present"));
        assert_eq!(cache.cached(&b), Some(("present".into(), false)));
        assert_eq!(cache.cached(&other_a), Some(("missing".into(), true)));
        assert_eq!(cache.get(&other_a).as_deref(), Some("missing"));
        cache.invalidate(target, &sources, &[]);
        assert_eq!(cache.get(&b), None);
        assert_eq!(cache.get(&other_a).as_deref(), Some("missing"));
    }

    #[test]
    fn the_oldest_model_and_its_file_are_evicted_together() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentIds::with_directory(dir.path().into());
        for i in 0..MAX_MODELS {
            let model = format!("owner/model-{i}");
            cache.restore(&model).unwrap();
            cache.put(entry(&model, 0), model.clone());
            cache.persist(&model).unwrap();
        }
        assert_eq!(
            cache.get(&entry("owner/model-0", 0)).as_deref(),
            Some("owner/model-0")
        );
        cache.restore("owner/new").unwrap();
        cache.put(entry("owner/new", 0), "new".into());
        cache.persist("owner/new").unwrap();
        assert_eq!(cache.len(), MAX_MODELS);
        assert_eq!(cache.get(&entry("owner/model-1", 0)), None);
        assert!(!model_path(dir.path(), "owner/model-1").exists());
        assert!(model_path(dir.path(), "owner/model-0").exists());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), MAX_MODELS);
    }

    #[test]
    fn one_models_snapshot_round_trips_in_lru_order_without_rewriting_clean_files() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentIds::with_directory(dir.path().into());
        let model = "owner/model";
        let a = entry(model, 0);
        let b = entry(model, 1);
        cache.put(a.clone(), "a".into());
        cache.put(b.clone(), "b".into());
        cache.put(entry("other", 0), "other".into());
        cache.get(&a);
        cache.persist(model).unwrap();
        assert!(!model_path(dir.path(), "other").exists());

        let path = model_path(dir.path(), model);
        let restored = SegmentIds::with_directory(dir.path().into());
        restored.restore(model).unwrap();
        fs::remove_file(&path).unwrap();
        restored.persist(model).unwrap();
        assert!(!path.exists(), "a clean bucket does not write");
        for i in 2..=MAX_ENTRIES {
            restored.put(entry(model, i), "new".into());
        }
        assert_eq!(restored.get(&b), None);
        assert_eq!(restored.get(&a).as_deref(), Some("a"));
        assert_eq!(restored.get(&entry("other", 0)), None);
    }

    #[test]
    fn invalid_model_files_are_cold_and_excess_files_are_pruned() {
        let dir = tempfile::tempdir().unwrap();
        let corrupt = model_path(dir.path(), "corrupt");
        let oversized = model_path(dir.path(), "oversized");
        fs::write(&corrupt, b"not json").unwrap();
        fs::File::create(&oversized)
            .unwrap()
            .set_len(MAX_PERSISTED_BYTES as u64 + 1)
            .unwrap();
        let cache = SegmentIds::with_directory(dir.path().into());
        cache.restore("corrupt").unwrap();
        cache.restore("oversized").unwrap();
        assert!(cache.is_empty());
        cache.put(entry("corrupt", 0), "rebuilt".into());
        cache.persist("corrupt").unwrap();
        let entries: Vec<(Key, String)> =
            serde_json::from_slice(&fs::read(corrupt).unwrap()).unwrap();
        assert_eq!(entries, [(entry("corrupt", 0), "rebuilt".into())]);

        for i in 0..MAX_MODELS {
            fs::write(model_path(dir.path(), &format!("extra-{i}")), b"[]").unwrap();
        }
        let leftover = dir.path().join(format!("{TEMP_PREFIX}abandoned"));
        fs::write(&leftover, b"[]").unwrap();
        let reopened = SegmentIds::with_directory(dir.path().into());
        reopened.restore("anything").unwrap();
        assert!(!leftover.exists());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), MAX_MODELS);
        reopened.put(entry("anything", 0), "new".into());
        reopened.persist("anything").unwrap();
        assert!(model_path(dir.path(), "anything").exists());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), MAX_MODELS);
    }

    #[test]
    fn a_full_snapshot_keeps_the_newest_entries_within_the_byte_limit() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentIds::with_directory(dir.path().into());
        let id = "x".repeat(MAX_PERSISTED_BYTES / 2);
        cache.put(entry("m", 0), id.clone());
        cache.put(entry("m", 1), id.clone());
        cache.persist("m").unwrap();
        assert!(
            fs::metadata(model_path(dir.path(), "m")).unwrap().len() <= MAX_PERSISTED_BYTES as u64
        );
        let restored = SegmentIds::with_directory(dir.path().into());
        restored.restore("m").unwrap();
        assert_eq!(restored.get(&entry("m", 0)), None);
        assert_eq!(restored.get(&entry("m", 1)).as_deref(), Some(id.as_str()));
    }
}
