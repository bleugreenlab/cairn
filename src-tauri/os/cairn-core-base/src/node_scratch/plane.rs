use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{ScratchAcceptedSnapshotSelector, ScratchChange};

use super::merge::Tree;
use super::store;

pub const UPLOAD_TTL_MS: i64 = 60 * 60 * 1000;
const RETAINED_SNAPSHOTS: usize = 2;
const MANIFEST_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MANIFEST_ENTRY_BYTES: usize = 192;
type ScratchGrant = (String, u64, String);

pub struct UploadSession {
    pub scratch_id: String,
    pub executor_id: String,
    pub generation: u64,
    pub changes: Vec<ScratchChange>,
    pub writer: String,
    pub staging: PathBuf,
    pub packs: Vec<PathBuf>,
    pub created_at_ms: i64,
}

#[derive(Clone)]
pub struct CasBinding {
    pub scratch_id: String,
    pub executor_id: String,
    pub generation: u64,
    pub expires_at: i64,
}

impl CasBinding {
    fn grant(&self) -> ScratchGrant {
        (
            self.executor_id.clone(),
            self.generation,
            self.scratch_id.clone(),
        )
    }
}

pub type CasHashes = BTreeMap<String, u64>;

pub struct CasUpload {
    pub binding: CasBinding,
    pub changes: Arc<[ScratchChange]>,
    pub writer: String,
    pub missing: CasHashes,
    pub verified: HashSet<String>,
}

struct CasSnapshot {
    id: String,
    expires_at: i64,
    manifest: String,
    hashes: Arc<CasHashes>,
}

type AcceptedScratchKey = (String, String);

struct AcceptedCasSnapshot {
    generation: u64,
    live: bool,
    id: String,
    hashes: Option<Arc<CasHashes>>,
}

#[must_use]
pub struct AcceptedScratchAccess {
    state: ScratchPlaneState,
    key: AcceptedScratchKey,
    selector: ScratchAcceptedSnapshotSelector,
    id: String,
}

impl AcceptedScratchAccess {
    pub fn rebind(&self, executor_id: &str, generation: u64) {
        let (executor, scratch) = &self.key;
        if executor != executor_id {
            return;
        }
        let mut grants = self.state.grants.lock().unwrap();
        let mut sessions = self.state.cas_sessions.lock().unwrap();
        let Some(snapshot) = sessions
            .accepted
            .get_mut(&self.key)
            .and_then(|snapshots| snapshots.get_mut(&self.selector))
            .filter(|snapshot| snapshot.id == self.id && snapshot.generation < generation)
        else {
            return;
        };
        grants.insert((executor.clone(), generation, scratch.clone()));
        snapshot.generation = generation;
        snapshot.live = true;
    }
}

impl Drop for AcceptedScratchAccess {
    fn drop(&mut self) {
        let mut sessions = self.state.cas_sessions.lock().unwrap();
        if let Some(snapshots) = sessions.accepted.get_mut(&self.key) {
            if snapshots
                .get(&self.selector)
                .is_some_and(|snapshot| snapshot.id == self.id)
            {
                snapshots.remove(&self.selector);
            }
            if snapshots.is_empty() {
                sessions.accepted.remove(&self.key);
            }
        }
    }
}

type AcceptedSnapshots = HashMap<ScratchAcceptedSnapshotSelector, AcceptedCasSnapshot>;

#[derive(Default)]
struct CasSessions {
    accepted: HashMap<AcceptedScratchKey, AcceptedSnapshots>,
    snapshots: HashMap<ScratchGrant, VecDeque<CasSnapshot>>,
    uploads: HashMap<String, CasUpload>,
    upload_by_grant: HashMap<ScratchGrant, String>,
}

impl CasSessions {
    fn retain_uploads(&mut self, keep: impl Fn(&CasBinding) -> bool) {
        self.uploads.retain(|_, upload| {
            if keep(&upload.binding) {
                true
            } else {
                self.upload_by_grant.remove(&upload.binding.grant());
                false
            }
        });
    }
}

pub struct CasUploadGrantRevoked;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotHold {
    pub snapshot_id: String,
    pub expires_at: i64,
    pub digests: Vec<String>,
}

struct CachedManifest {
    scratch_id: String,
    digest: String,
    tree: Arc<Tree>,
    bytes: usize,
}

#[derive(Default)]
struct ManifestCache {
    entries: VecDeque<CachedManifest>,
    bytes: usize,
}

impl ManifestCache {
    fn get(&mut self, scratch_id: &str, digest: &str) -> Option<Arc<Tree>> {
        let position = self
            .entries
            .iter()
            .position(|entry| entry.scratch_id == scratch_id && entry.digest == digest)?;
        let entry = self.entries.remove(position)?;
        let tree = Arc::clone(&entry.tree);
        self.entries.push_back(entry);
        Some(tree)
    }

    fn remove(&mut self, scratch_id: &str) {
        self.entries.retain(|entry| entry.scratch_id != scratch_id);
        self.bytes = self.entries.iter().map(|entry| entry.bytes).sum();
    }

    fn insert(&mut self, entry: CachedManifest, limit: usize) {
        self.remove(&entry.scratch_id);
        if entry.bytes > limit {
            return;
        }
        self.bytes += entry.bytes;
        self.entries.push_back(entry);
        while self.bytes > limit {
            let evicted = self.entries.pop_front().expect("an over-limit cache entry");
            self.bytes -= evicted.bytes;
        }
    }
}

#[derive(Clone, Default)]
pub struct ScratchPlaneState {
    grants: Arc<Mutex<HashSet<ScratchGrant>>>,
    uploads: Arc<Mutex<HashMap<String, UploadSession>>>,
    locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    cas_sessions: Arc<Mutex<CasSessions>>,
    manifests: Arc<Mutex<ManifestCache>>,
    subscribed: Arc<AtomicBool>,
    throughput: Arc<Mutex<HashMap<String, f64>>>,
}

pub const UNMEASURED_REMOTE_BYTES_PER_SECOND: f64 = 10.0 * 1024.0 * 1024.0;
pub const UNMEASURED_COLOCATED_BYTES_PER_SECOND: f64 = 100.0 * 1024.0 * 1024.0;
const THROUGHPUT_WEIGHT: f64 = 0.3;
const THROUGHPUT_MIN_BYTES: u64 = 256 * 1024;

impl ScratchPlaneState {
    pub fn observe_throughput(&self, executor_id: &str, bytes: u64, ms: u64) {
        if bytes < THROUGHPUT_MIN_BYTES || ms == 0 {
            return;
        }
        let observed = bytes as f64 / (ms as f64 / 1000.0);
        let mut throughput = self.throughput.lock().unwrap();
        let average = throughput.entry(executor_id.to_owned()).or_insert(observed);
        *average = *average * (1.0 - THROUGHPUT_WEIGHT) + observed * THROUGHPUT_WEIGHT;
    }

    pub fn throughput(&self, executor_id: &str, colocated: bool) -> f64 {
        self.throughput
            .lock()
            .unwrap()
            .get(executor_id)
            .copied()
            .unwrap_or(if colocated {
                UNMEASURED_COLOCATED_BYTES_PER_SECOND
            } else {
                UNMEASURED_REMOTE_BYTES_PER_SECOND
            })
    }

    pub fn claim_subscription(&self) -> bool {
        !self.subscribed.swap(true, Ordering::SeqCst)
    }

    pub fn authorize(&self, executor_id: &str, generation: u64, scratch_id: &str) {
        self.grants.lock().unwrap().insert((
            executor_id.to_owned(),
            generation,
            scratch_id.to_owned(),
        ));
    }

    pub fn authorizes(&self, executor_id: &str, generation: u64, scratch_id: &str) -> bool {
        self.grants.lock().unwrap().contains(&(
            executor_id.to_owned(),
            generation,
            scratch_id.to_owned(),
        ))
    }

    pub fn authorize_accepted_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        scratch_id: &str,
        selector: &ScratchAcceptedSnapshotSelector,
    ) -> Option<AcceptedScratchAccess> {
        let key = (executor_id.to_owned(), scratch_id.to_owned());
        let grants = self.grants.lock().unwrap();
        if !grants.contains(&(key.0.clone(), generation, key.1.clone())) {
            return None;
        }
        let mut sessions = self.cas_sessions.lock().unwrap();
        let snapshots = sessions.accepted.entry(key.clone()).or_default();
        let std::collections::hash_map::Entry::Vacant(entry) = snapshots.entry(selector.clone())
        else {
            return None;
        };
        let id = uuid::Uuid::new_v4().to_string();
        entry.insert(AcceptedCasSnapshot {
            generation,
            live: true,
            id: id.clone(),
            hashes: None,
        });
        let selector = selector.clone();
        Some(AcceptedScratchAccess {
            state: self.clone(),
            key,
            selector,
            id,
        })
    }

    pub fn accepted_snapshot_id(
        &self,
        binding: &CasBinding,
        selector: &ScratchAcceptedSnapshotSelector,
    ) -> Option<String> {
        self.cas_sessions
            .lock()
            .unwrap()
            .accepted
            .get(&(binding.executor_id.clone(), binding.scratch_id.clone()))?
            .get(selector)
            .filter(|snapshot| snapshot.live && snapshot.generation == binding.generation)
            .map(|snapshot| snapshot.id.clone())
    }

    pub fn retain_accepted_snapshot(
        &self,
        binding: &CasBinding,
        selector: &ScratchAcceptedSnapshotSelector,
        id: &str,
        hashes: Arc<CasHashes>,
    ) -> Option<()> {
        let mut sessions = self.cas_sessions.lock().unwrap();
        let snapshot = sessions
            .accepted
            .get_mut(&(binding.executor_id.clone(), binding.scratch_id.clone()))?
            .get_mut(selector)?;
        if !snapshot.live || snapshot.generation != binding.generation || snapshot.id != id {
            return None;
        }
        snapshot.hashes = Some(hashes);
        Some(())
    }

    pub fn revoke_connection(&self, executor_id: &str, generation: u64) {
        let mut grants = self.grants.lock().unwrap();
        grants.retain(|(executor, held, _)| executor != executor_id || *held != generation);
        let mut sessions = self.cas_sessions.lock().unwrap();
        sessions
            .snapshots
            .retain(|(executor, held, _), _| executor != executor_id || *held != generation);
        for ((executor, _), snapshots) in &mut sessions.accepted {
            if executor == executor_id {
                for snapshot in snapshots
                    .values_mut()
                    .filter(|snapshot| snapshot.generation == generation)
                {
                    snapshot.live = false;
                }
            }
        }
        drop(grants);
        sessions.retain_uploads(|binding| {
            binding.executor_id != executor_id || binding.generation != generation
        });
        drop(sessions);
        self.discard_uploads(|upload| {
            upload.executor_id == executor_id && upload.generation == generation
        });
    }

    pub fn revoke_scratch(&self, scratch_id: &str) {
        let mut grants = self.grants.lock().unwrap();
        grants.retain(|(_, _, held)| held != scratch_id);
        let mut sessions = self.cas_sessions.lock().unwrap();
        sessions
            .snapshots
            .retain(|(_, _, held), _| held != scratch_id);
        sessions.accepted.retain(|(_, held), _| held != scratch_id);
        drop(grants);
        sessions.retain_uploads(|binding| binding.scratch_id != scratch_id);
        drop(sessions);
        self.discard_uploads(|upload| upload.scratch_id == scratch_id);
        self.manifests.lock().unwrap().remove(scratch_id);
        self.locks.lock().unwrap().remove(scratch_id);
    }

    pub fn lock(&self, scratch_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.locks
            .lock()
            .unwrap()
            .entry(scratch_id.to_owned())
            .or_default()
            .clone()
    }

    pub fn expire_cas(&self, now_ms: i64) {
        let mut sessions = self.cas_sessions.lock().unwrap();
        sessions.snapshots.retain(|_, snapshots| {
            snapshots.retain(|snapshot| snapshot.expires_at > now_ms);
            !snapshots.is_empty()
        });
        sessions.retain_uploads(|binding| binding.expires_at > now_ms);
    }

    pub fn cas_snapshot_id(&self, binding: &CasBinding, manifest: &str) -> Option<String> {
        self.cas_sessions
            .lock()
            .unwrap()
            .snapshots
            .get(&binding.grant())?
            .iter()
            .find(|snapshot| snapshot.manifest == manifest)
            .map(|snapshot| snapshot.id.clone())
    }

    pub fn retain_cas_snapshot(
        &self,
        id: String,
        binding: &CasBinding,
        manifest: String,
        hashes: Arc<CasHashes>,
    ) -> Option<String> {
        let grant = binding.grant();
        let grants = self.grants.lock().unwrap();
        if !grants.contains(&grant) {
            return Some(id);
        }
        let mut sessions = self.cas_sessions.lock().unwrap();
        let snapshots = sessions.snapshots.entry(grant).or_default();
        snapshots.retain(|snapshot| snapshot.id != id);
        let superseded = (snapshots.len() == RETAINED_SNAPSHOTS)
            .then(|| snapshots.pop_front().expect("full snapshot window").id);
        snapshots.push_back(CasSnapshot {
            id,
            expires_at: binding.expires_at,
            manifest,
            hashes,
        });
        superseded
    }

    pub fn cas_snapshot_size(
        &self,
        id: &str,
        executor: &str,
        generation: u64,
        scratch: &str,
        digest: &str,
    ) -> Option<u64> {
        let key = (executor.to_owned(), generation, scratch.to_owned());
        let sessions = self.cas_sessions.lock().unwrap();
        if let Some(snapshot) = sessions
            .snapshots
            .get(&key)
            .and_then(|snapshots| snapshots.iter().find(|snapshot| snapshot.id == id))
        {
            return snapshot.hashes.get(digest).copied();
        }
        sessions
            .accepted
            .get(&(key.0, key.2))?
            .values()
            .find(|snapshot| {
                snapshot.live && snapshot.generation == generation && snapshot.id == id
            })?
            .hashes
            .as_ref()?
            .get(digest)
            .copied()
    }

    pub fn cas_snapshots(&self, binding: &CasBinding) -> Vec<Arc<CasHashes>> {
        self.cas_sessions
            .lock()
            .unwrap()
            .snapshots
            .get(&binding.grant())
            .into_iter()
            .flatten()
            .map(|snapshot| Arc::clone(&snapshot.hashes))
            .collect()
    }

    pub fn snapshots_holding(
        &self,
        scratch_id: &str,
        digests: &[String],
        now_ms: i64,
    ) -> Vec<SnapshotHold> {
        self.cas_sessions
            .lock()
            .unwrap()
            .snapshots
            .iter()
            .filter(|((_, _, held), _)| held == scratch_id)
            .flat_map(|(_, snapshots)| snapshots)
            .filter(|snapshot| snapshot.expires_at > now_ms)
            .filter_map(|snapshot| {
                let digests: Vec<String> = digests
                    .iter()
                    .filter(|digest| snapshot.hashes.contains_key(*digest))
                    .cloned()
                    .collect();
                (!digests.is_empty()).then(|| SnapshotHold {
                    snapshot_id: snapshot.id.clone(),
                    expires_at: snapshot.expires_at,
                    digests,
                })
            })
            .collect()
    }

    pub fn cached_manifest(&self, scratch_id: &str, digest: &str) -> Option<Arc<Tree>> {
        self.manifests.lock().unwrap().get(scratch_id, digest)
    }

    pub fn cache_manifest(&self, scratch_id: &str, digest: &str, tree: Arc<Tree>) {
        let bytes = tree
            .keys()
            .map(|path| path.len() + MANIFEST_ENTRY_BYTES)
            .sum();
        self.manifests.lock().unwrap().insert(
            CachedManifest {
                scratch_id: scratch_id.to_owned(),
                digest: digest.to_owned(),
                tree,
                bytes,
            },
            MANIFEST_CACHE_BYTES,
        );
    }

    pub fn replace_cas_upload(
        &self,
        id: String,
        upload: CasUpload,
    ) -> Result<Option<String>, CasUploadGrantRevoked> {
        let grant = upload.binding.grant();
        let grants = self.grants.lock().unwrap();
        if !grants.contains(&grant) {
            return Err(CasUploadGrantRevoked);
        }
        let mut sessions = self.cas_sessions.lock().unwrap();
        let superseded = sessions.upload_by_grant.insert(grant, id.clone());
        if let Some(old_id) = &superseded {
            sessions.uploads.remove(old_id);
        }
        sessions.uploads.insert(id, upload);
        Ok(superseded)
    }

    pub fn cas_upload<T>(&self, id: &str, read: impl FnOnce(&CasUpload) -> T) -> Option<T> {
        self.cas_sessions.lock().unwrap().uploads.get(id).map(read)
    }

    pub fn verify_cas_upload(&self, id: &str, digests: impl IntoIterator<Item = String>) -> bool {
        self.cas_sessions
            .lock()
            .unwrap()
            .uploads
            .get_mut(id)
            .is_some_and(|upload| {
                upload.verified.extend(digests);
                true
            })
    }

    pub fn finish_cas_upload(&self, id: &str) {
        let mut sessions = self.cas_sessions.lock().unwrap();
        if let Some(upload) = sessions.uploads.remove(id) {
            sessions.upload_by_grant.remove(&upload.binding.grant());
        }
    }

    pub fn expire_uploads(&self, now_ms: i64) {
        self.discard_uploads(|upload| upload.created_at_ms + UPLOAD_TTL_MS < now_ms);
    }

    fn discard_uploads(&self, discard: impl Fn(&UploadSession) -> bool) {
        let discarded: Vec<UploadSession> = {
            let mut uploads = self.uploads.lock().unwrap();
            let ids: Vec<String> = uploads
                .iter()
                .filter(|(_, upload)| discard(upload))
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| uploads.remove(&id))
                .collect()
        };
        for upload in discarded {
            let _ = std::fs::remove_dir_all(upload.staging);
        }
    }

    pub fn live_staging_paths(&self) -> HashSet<PathBuf> {
        self.uploads
            .lock()
            .unwrap()
            .values()
            .map(|upload| upload.staging.clone())
            .collect()
    }

    pub fn insert_upload(&self, id: String, session: UploadSession) {
        self.uploads.lock().unwrap().insert(id, session);
    }

    pub fn upload<T>(&self, id: &str, read: impl FnOnce(&UploadSession) -> T) -> Option<T> {
        self.uploads.lock().unwrap().get(id).map(read)
    }

    pub fn note_pack(&self, id: &str, path: PathBuf) {
        if let Some(session) = self.uploads.lock().unwrap().get_mut(id) {
            session.packs.push(path);
        }
    }

    pub fn finish_upload(&self, id: &str) {
        let session = self.uploads.lock().unwrap().remove(id);
        if let Some(session) = session {
            let _ = std::fs::remove_dir_all(session.staging);
        }
    }
}

pub fn uploads_root(config_dir: &Path) -> PathBuf {
    store::store_root(config_dir).join(".uploads")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(scratch: &str, digest: &str, bytes: usize) -> CachedManifest {
        CachedManifest {
            scratch_id: scratch.into(),
            digest: digest.into(),
            tree: Arc::default(),
            bytes,
        }
    }

    #[test]
    fn accepted_snapshot_requires_the_exact_live_dispatch_grant() {
        let plane = ScratchPlaneState::default();
        let binding = CasBinding {
            executor_id: "exec".into(),
            generation: 2,
            scratch_id: "scratch".into(),
            expires_at: 100,
        };
        let selector = ScratchAcceptedSnapshotSelector {
            attempt_id: "attempt".into(),
            claim_id: "claim".into(),
        };
        let grant = || plane.authorize_accepted_snapshot("exec", 2, "scratch", &selector);
        assert!(grant().is_none());
        plane.authorize("exec", 2, "scratch");
        let access = grant().unwrap();
        assert!(grant().is_none());
        let id = plane.accepted_snapshot_id(&binding, &selector).unwrap();
        assert!(plane
            .accepted_snapshot_id(
                &binding,
                &ScratchAcceptedSnapshotSelector {
                    attempt_id: "other".into(),
                    ..selector.clone()
                }
            )
            .is_none());
        assert!(plane
            .accepted_snapshot_id(
                &binding,
                &ScratchAcceptedSnapshotSelector {
                    claim_id: "other".into(),
                    ..selector.clone()
                }
            )
            .is_none());
        assert!(plane
            .retain_accepted_snapshot(
                &binding,
                &selector,
                &id,
                Arc::new(CasHashes::from([("blob".into(), 5)])),
            )
            .is_some());
        assert_eq!(
            plane.cas_snapshot_size(&id, "exec", 2, "scratch", "blob"),
            Some(5)
        );
        assert_eq!(
            plane.cas_snapshot_size(&id, "exec", 1, "scratch", "blob"),
            None
        );
        assert_eq!(
            plane.cas_snapshot_size(&id, "other", 2, "scratch", "blob"),
            None
        );
        assert_eq!(
            plane.cas_snapshot_size(&id, "exec", 2, "other", "blob"),
            None
        );
        assert_eq!(
            plane.cas_snapshot_size(&id, "exec", 2, "scratch", "unrelated"),
            None
        );
        assert!(plane.cas_snapshots(&binding).is_empty());
        assert!(plane
            .snapshots_holding("scratch", &["blob".into()], 0)
            .is_empty());
        plane.revoke_connection("exec", 2);
        assert!(plane.accepted_snapshot_id(&binding, &selector).is_none());
        assert_eq!(
            plane.cas_snapshot_size(&id, "exec", 2, "scratch", "blob"),
            None
        );
        access.rebind("other", 3);
        assert!(!plane.authorizes("other", 3, "scratch"));
        access.rebind("exec", 3);
        assert!(plane.authorizes("exec", 3, "scratch"));
        assert_eq!(
            plane.cas_snapshot_size(&id, "exec", 3, "scratch", "blob"),
            Some(5)
        );
        assert_eq!(
            plane.cas_snapshot_size(&id, "exec", 2, "scratch", "blob"),
            None
        );
        drop(access);
        assert_eq!(
            plane.cas_snapshot_size(&id, "exec", 3, "scratch", "blob"),
            None
        );
    }

    #[test]
    fn manifest_cache_keeps_recent_heads_within_its_byte_limit() {
        let mut cache = ManifestCache::default();
        cache.insert(manifest("a", "1", 40), 100);
        cache.insert(manifest("b", "1", 40), 100);
        assert!(cache.get("a", "1").is_some());
        cache.insert(manifest("c", "1", 40), 100);
        assert!(cache.get("b", "1").is_none(), "least recently used");
        cache.insert(manifest("a", "2", 60), 100);
        assert!(cache.get("a", "1").is_none(), "superseded head");
        assert!(cache.get("a", "2").is_some());
        assert_eq!(cache.bytes, 100);
        cache.insert(manifest("a", "3", 101), 100);
        assert!(cache.get("a", "3").is_none());
        assert!(cache.get("c", "1").is_some());
        assert_eq!(cache.bytes, 40);
    }
}
