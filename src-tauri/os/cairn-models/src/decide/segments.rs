use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use cairn_domain::decision::SegmentSource;
use sha2::{Digest, Sha256};

use crate::interface::complete::{Complete, CompletionCall, CompletionError, CompletionWire};
use crate::wire::decisions::http::DecisionsEndpoint;
use crate::wire::systemone::segments::{SegmentCheckReply, SegmentCheckRequest, SegmentRequest};

const MAX_ENTRIES: usize = 4096;
const MAX_MODELS: usize = 32;
const MAX_PERSISTED_BYTES: usize = 4 * 1024 * 1024;
const TEMP_PREFIX: &str = ".segment-ids-";

#[derive(Debug, Clone, Copy)]
pub struct SegmentTarget<'a> {
    pub endpoint: &'a DecisionsEndpoint,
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

#[derive(Debug, Default)]
pub struct SegmentIds {
    directory: Option<PathBuf>,
    state: Mutex<Cache>,
}

#[derive(Debug, Default)]
struct Cache {
    models: HashMap<String, ModelIds>,
    clock: u64,
    disk_ready: bool,
}

#[derive(Debug, Default)]
struct ModelIds {
    ids: HashMap<Arc<Key>, (String, u64)>,
    order: BTreeMap<u64, Arc<Key>>,
    used: u64,
    dirty: bool,
}

impl ModelIds {
    fn get(&mut self, key: &Key, tick: u64, expected: Option<&str>) -> Option<String> {
        let (stored, (id, previous)) = self.ids.get_key_value(key)?;
        if expected.is_some_and(|expected| id != expected) {
            return None;
        }
        let id = id.clone();
        self.used = tick;
        if self
            .order
            .last_key_value()
            .is_some_and(|(last, _)| last != previous)
        {
            let stored = Arc::clone(stored);
            self.order.remove(previous);
            self.order.insert(tick, Arc::clone(&stored));
            self.ids.get_mut(&stored).expect("key is indexed").1 = tick;
            self.dirty = true;
        }
        Some(id)
    }

    fn put(&mut self, key: Key, id: String, tick: u64) {
        let key = Arc::new(key);
        if let Some((_, previous)) = self.ids.insert(Arc::clone(&key), (id, tick)) {
            self.order.remove(&previous);
        }
        self.order.insert(tick, key);
        if self.ids.len() > MAX_ENTRIES {
            let (_, oldest) = self.order.pop_first().expect("entry limit exceeded");
            self.ids.remove(&oldest);
        }
        self.used = tick;
        self.dirty = true;
    }

    fn remove(&mut self, key: &Key) {
        if let Some((_, tick)) = self.ids.remove(key) {
            self.order.remove(&tick);
            self.dirty = true;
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
            self.put(key, id, *clock);
        }
        self.dirty = false;
    }

    fn write(&self, path: &Path, directory: &Path) -> io::Result<()> {
        let mut newest_first = Vec::new();
        let mut size = 2;
        for key in self.order.values().rev() {
            let bytes = serde_json::to_vec(&(key.as_ref(), &self.ids[key].0))?;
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
        let used = self.tick();
        let mut bucket = ModelIds {
            used,
            ..ModelIds::default()
        };
        if self.disk_ready {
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
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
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
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.models.get(model).is_some_and(|ids| ids.dirty) {
            return Ok(());
        }
        state.prepare_disk(directory)?;
        let path = model_path(directory, model);
        if !path.try_exists()? {
            let resident = state
                .models
                .keys()
                .map(|model| model_path(directory, model))
                .collect();
            prune(directory, MAX_MODELS - 1, false, &resident)?;
        }
        let ids = state.models.get_mut(model).expect("model is dirty");
        ids.write(&path, directory)?;
        ids.dirty = false;
        Ok(())
    }

    fn get(&self, key: &Key) -> Option<String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let tick = state.tick();
        state.models.get_mut(&key.model)?.get(key, tick, None)
    }

    fn confirmed(&self, key: &Key, id: &str) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let tick = state.tick();
        if let Some(ids) = state.models.get_mut(&key.model) {
            ids.get(key, tick, Some(id));
        }
    }

    fn put(&self, key: Key, id: String) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.admit(&key.model, self.directory.as_deref());
        let tick = state.tick();
        state
            .models
            .get_mut(&key.model)
            .expect("model is admitted")
            .put(key, id, tick);
    }

    pub fn len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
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
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ids) = state.models.get_mut(target.model) else {
            return;
        };
        for source in sources {
            let key = key(target, source);
            if missing.is_empty()
                || ids
                    .ids
                    .get(&key)
                    .is_some_and(|(id, _)| missing.contains(id))
            {
                ids.remove(&key);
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
        timeout: &dyn Fn() -> Result<Duration, CompletionError>,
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
            let (built, stats) =
                ensure_segments(complete, self.target, self.sources, self.ids, timeout)?;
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
    timeout: &dyn Fn() -> Result<Duration, CompletionError>,
) -> Result<(Vec<String>, SegmentStats), CompletionError> {
    let mut stats = SegmentStats::default();
    let mut checked = HashMap::new();
    for source in sources {
        let key = key(target, source);
        if let Some(id) = ids.get(&key) {
            checked.insert(key, id);
        }
    }
    if !checked.is_empty() {
        let mut requested: Vec<_> = checked.values().cloned().collect();
        requested.sort_unstable();
        requested.dedup();
        let reply = check_segments(complete, target, &requested, timeout()?)?;
        let mut reported: Vec<_> = reply
            .present
            .iter()
            .chain(&reply.missing)
            .cloned()
            .collect();
        reported.sort_unstable();
        if reported != requested
            || reply.hits != reply.present.len() as u64
            || reply.total != requested.len() as u64
        {
            return Err(CompletionError::InvalidResponse(
                "segment check did not account for each requested ID exactly once".into(),
            ));
        }
        if !reply.missing.is_empty() {
            ids.invalidate(target, sources, &reply.missing);
            checked.retain(|_, id| !reply.missing.contains(id));
        }
    }

    stats.checked_hits = checked.len();
    let ordered: Result<Vec<_>, CompletionError> = sources
        .iter()
        .map(|source| {
            let key = key(target, source);
            if let Some(id) = checked.get(&key) {
                ids.confirmed(&key, id);
                return Ok(id.clone());
            }
            let request = SegmentRequest {
                model: target.model.to_string(),
                content: source.content.clone(),
                path: source.path.clone(),
                codec: target.codec.map(str::to_string),
                frame: target.frame.map(str::to_string),
            };
            let built = complete
                .complete(CompletionCall::whole(
                    CompletionWire::Segments(target.endpoint),
                    request.body(),
                    timeout()?,
                ))?
                .into_segment()?;
            if built.built {
                stats.built += 1;
            } else {
                stats.server_hits += 1;
            }
            checked.insert(key.clone(), built.segment.clone());
            ids.put(key, built.segment.clone());
            Ok(built.segment)
        })
        .collect();
    Ok((ordered?, stats))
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
        cache.confirmed(&second, "id");
        cache.confirmed(&entry("a", 2), "stale-id");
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
        let endpoint = DecisionsEndpoint {
            provider_name: "test".into(),
            backend_key: "test".into(),
            url: "http://localhost:9/v1/systemone".into(),
            headers: Vec::new(),
            context_limits: None,
            extras: Default::default(),
            withdrawal: None,
        };
        let target = SegmentTarget {
            endpoint: &endpoint,
            model: "a",
            codec: None,
            frame: None,
        };
        let other = SegmentTarget {
            model: "b",
            ..target
        };
        let sources = [
            SegmentSource {
                path: "a.rs".into(),
                content: "a".into(),
            },
            SegmentSource {
                path: "b.rs".into(),
                content: "b".into(),
            },
        ];
        let a = key(target, &sources[0]);
        let b = key(target, &sources[1]);
        let other_a = key(other, &sources[0]);
        cache.put(a.clone(), "missing".into());
        cache.put(b.clone(), "present".into());
        cache.put(other_a.clone(), "missing".into());
        cache.invalidate(target, &sources, &["missing".into()]);
        assert_eq!(cache.get(&a), None);
        assert_eq!(cache.get(&b).as_deref(), Some("present"));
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
