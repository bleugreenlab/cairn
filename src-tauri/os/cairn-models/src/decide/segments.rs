use std::collections::HashMap;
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    url: String,
    model: String,
    codec: Option<String>,
    frame: Option<String>,
    path: String,
    content: [u8; 32],
}

#[derive(Debug, Default)]
pub struct SegmentIds {
    ids: Mutex<HashMap<Key, String>>,
}

fn key(target: SegmentTarget<'_>, source: &SegmentSource) -> Key {
    Key {
        url: target.endpoint.url.clone(),
        model: target.model.to_string(),
        codec: target.codec.map(str::to_string),
        frame: target.frame.map(str::to_string),
        path: source.path.clone(),
        content: Sha256::digest(source.content.as_bytes()).into(),
    }
}

impl SegmentIds {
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
) -> Result<Vec<String>, DecideError> {
    sources
        .iter()
        .map(|source| {
            let key = key(target, source);
            if let Some(id) = ids.get(&key) {
                return Ok(id);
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
            ids.put(key, built.segment.clone());
            Ok(built.segment)
        })
        .collect()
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
