use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::ScratchChange;

use super::store;

pub const UPLOAD_TTL_MS: i64 = 60 * 60 * 1000;
const RETAINED_SNAPSHOTS: usize = 2;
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

#[derive(Default)]
struct CasSessions {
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

#[derive(Clone, Default)]
pub struct ScratchPlaneState {
    grants: Arc<Mutex<HashSet<ScratchGrant>>>,
    uploads: Arc<Mutex<HashMap<String, UploadSession>>>,
    locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    cas_sessions: Arc<Mutex<CasSessions>>,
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

    pub fn revoke_connection(&self, executor_id: &str, generation: u64) {
        self.grants
            .lock()
            .unwrap()
            .retain(|(executor, held, _)| executor != executor_id || *held != generation);
        let mut sessions = self.cas_sessions.lock().unwrap();
        sessions
            .snapshots
            .retain(|(executor, held, _), _| executor != executor_id || *held != generation);
        sessions.retain_uploads(|binding| {
            binding.executor_id != executor_id || binding.generation != generation
        });
        drop(sessions);
        self.discard_uploads(|upload| {
            upload.executor_id == executor_id && upload.generation == generation
        });
    }

    pub fn revoke_scratch(&self, scratch_id: &str) {
        self.grants
            .lock()
            .unwrap()
            .retain(|(_, _, held)| held != scratch_id);
        let mut sessions = self.cas_sessions.lock().unwrap();
        sessions
            .snapshots
            .retain(|(_, _, held), _| held != scratch_id);
        sessions.retain_uploads(|binding| binding.scratch_id != scratch_id);
        drop(sessions);
        self.discard_uploads(|upload| upload.scratch_id == scratch_id);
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
        self.cas_sessions
            .lock()
            .unwrap()
            .snapshots
            .get(&(executor.to_owned(), generation, scratch.to_owned()))?
            .iter()
            .find(|snapshot| snapshot.id == id)?
            .hashes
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
