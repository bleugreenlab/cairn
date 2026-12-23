use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use cairn_domain::decision::SegmentSource;
use sha2::{Digest, Sha256};

use crate::interface::complete::{Complete, CompletionCall, CompletionError, CompletionWire};
use crate::interface::decide::DecideError;
use crate::wire::decisions::http::DecisionsEndpoint;
use crate::wire::systemone::segments::{SegmentCheckReply, SegmentCheckRequest, SegmentRequest};

const MAX_ENTRIES: usize = 4096;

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
    ids: Mutex<HashMap<Key, String>>,
    persistence: Mutex<bool>,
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

const MAX_PERSISTED_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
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
    pub fn restore(&self, path: &Path) {
        let mut restored = self.persistence.lock().unwrap_or_else(|e| e.into_inner());
        if *restored {
            return;
        }
        *restored = true;
        let Ok(file) = std::fs::File::open(path) else {
            return;
        };
        let mut bytes = Vec::new();
        if file
            .take(MAX_PERSISTED_BYTES + 1)
            .read_to_end(&mut bytes)
            .is_err()
            || bytes.len() as u64 > MAX_PERSISTED_BYTES
        {
            return;
        }
        if let Ok(entries) = serde_json::from_slice::<Vec<(Key, String)>>(&bytes) {
            let mut ids = self.ids.lock().unwrap_or_else(|e| e.into_inner());
            let available = MAX_ENTRIES.saturating_sub(ids.len());
            for (key, id) in entries.into_iter().take(available) {
                ids.entry(key).or_insert(id);
            }
        }
    }

    pub fn persist(&self, path: &Path) -> std::io::Result<()> {
        let _serial = self.persistence.lock().unwrap_or_else(|e| e.into_inner());
        let bytes = {
            let ids = self.ids.lock().unwrap_or_else(|e| e.into_inner());
            serde_json::to_vec(&ids.iter().collect::<Vec<_>>())?
        };
        if bytes.len() as u64 <= MAX_PERSISTED_BYTES {
            let Some(parent) = path.parent() else {
                return Ok(());
            };
            let mut file = tempfile::NamedTempFile::new_in(parent)?;
            file.write_all(&bytes)?;
            file.persist(path)?;
        }
        Ok(())
    }

    fn get(&self, key: &Key) -> Option<String> {
        self.ids
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(key)
            .cloned()
    }

    fn put(&self, key: Key, id: String) {
        let mut ids = self.ids.lock().unwrap_or_else(|error| error.into_inner());
        if ids.len() >= MAX_ENTRIES {
            ids.clear();
        }
        ids.insert(key, id);
    }

    pub fn len(&self) -> usize {
        self.ids
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len()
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
        let mut ids = self.ids.lock().unwrap_or_else(|error| error.into_inner());
        for source in sources {
            let key = key(target, source);
            if missing.is_empty() || ids.get(&key).is_some_and(|id| missing.contains(id)) {
                ids.remove(&key);
            }
        }
    }
}

pub fn ensure_segments(
    complete: &dyn Complete,
    target: SegmentTarget<'_>,
    sources: &[SegmentSource],
    ids: &SegmentIds,
    timeout: &dyn Fn() -> Result<Duration, CompletionError>,
) -> Result<(Vec<String>, SegmentStats), DecideError> {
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
            )
            .into());
        }
        if !reply.missing.is_empty() {
            ids.invalidate(target, sources, &reply.missing);
            checked.retain(|_, id| !reply.missing.contains(id));
        }
    }

    stats.checked_hits = checked.len();
    let ordered: Result<Vec<_>, DecideError> = sources
        .iter()
        .map(|source| {
            let key = key(target, source);
            if let Some(id) = checked.get(&key) {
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
) -> Result<SegmentCheckReply, DecideError> {
    let request = SegmentCheckRequest {
        model: target.model.to_string(),
        segments: segments.to_vec(),
        frame: target.frame.map(str::to_string),
    };
    Ok(complete
        .complete(CompletionCall::whole(
            CompletionWire::SegmentCheck(target.endpoint),
            request.body(),
            timeout,
        ))?
        .into_segment_check()?)
}
