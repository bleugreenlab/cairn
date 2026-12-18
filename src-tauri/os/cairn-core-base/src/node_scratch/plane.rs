use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::ScratchChange;

use super::store;

pub const UPLOAD_TTL_MS: i64 = 60 * 60 * 1000;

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

#[derive(Clone, Default)]
pub struct ScratchPlaneState {
    grants: Arc<Mutex<HashSet<(String, u64, String)>>>,
    uploads: Arc<Mutex<HashMap<String, UploadSession>>>,
    locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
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
        let abandoned: Vec<UploadSession> = {
            let mut uploads = self.uploads.lock().unwrap();
            let ids: Vec<String> = uploads
                .iter()
                .filter(|(_, upload)| {
                    upload.executor_id == executor_id && upload.generation == generation
                })
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| uploads.remove(&id))
                .collect()
        };
        for upload in abandoned {
            let _ = std::fs::remove_dir_all(upload.staging);
        }
    }

    pub fn revoke_scratch(&self, scratch_id: &str) {
        self.grants
            .lock()
            .unwrap()
            .retain(|(_, _, held)| held != scratch_id);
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

    pub fn expire_uploads(&self, now_ms: i64) {
        let expired: Vec<UploadSession> = {
            let mut uploads = self.uploads.lock().unwrap();
            let ids: Vec<String> = uploads
                .iter()
                .filter(|(_, upload)| upload.created_at_ms + UPLOAD_TTL_MS < now_ms)
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| uploads.remove(&id))
                .collect()
        };
        for upload in expired {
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
