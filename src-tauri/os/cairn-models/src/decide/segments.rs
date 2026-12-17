use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use cairn_domain::decision::SegmentSource;
use sha2::{Digest, Sha256};

use crate::interface::complete::{Complete, CompletionCall, CompletionError, CompletionWire};
use crate::interface::decide::DecideError;
use crate::wire::decisions::http::DecisionsEndpoint;
use crate::wire::systemone::segments::SegmentRequest;

const MAX_ENTRIES: usize = 4096;

type Key = (String, String, String, [u8; 32]);

#[derive(Debug, Default)]
pub struct SegmentIds {
    ids: Mutex<HashMap<Key, String>>,
}

fn key(endpoint: &DecisionsEndpoint, model: &str, source: &SegmentSource) -> Key {
    (
        endpoint.url.clone(),
        model.to_string(),
        source.path.clone(),
        Sha256::digest(source.content.as_bytes()).into(),
    )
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
        endpoint: &DecisionsEndpoint,
        model: &str,
        sources: &[SegmentSource],
        missing: &[String],
    ) {
        let mut ids = self.ids.lock().unwrap_or_else(|error| error.into_inner());
        for source in sources {
            let key = key(endpoint, model, source);
            if missing.is_empty() || ids.get(&key).is_some_and(|id| missing.contains(id)) {
                ids.remove(&key);
            }
        }
    }
}

pub fn ensure_segments(
    complete: &dyn Complete,
    endpoint: &DecisionsEndpoint,
    model: &str,
    sources: &[SegmentSource],
    ids: &SegmentIds,
    timeout: &dyn Fn() -> Result<Duration, CompletionError>,
) -> Result<Vec<String>, DecideError> {
    sources
        .iter()
        .map(|source| {
            let key = key(endpoint, model, source);
            if let Some(id) = ids.get(&key) {
                return Ok(id);
            }
            let request = SegmentRequest {
                model: model.to_string(),
                content: source.content.clone(),
                path: source.path.clone(),
            };
            let built = complete
                .complete(CompletionCall::whole(
                    CompletionWire::Segments(endpoint),
                    request.body(),
                    timeout()?,
                ))?
                .into_segment()?;
            ids.put(key, built.segment.clone());
            Ok(built.segment)
        })
        .collect()
}
