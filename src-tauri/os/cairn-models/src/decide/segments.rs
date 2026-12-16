//! The ids of System One state segments already built, and building the
//! ones a call needs that are not.
//!
//! A segment id is the server's name for content it tokenized and cached,
//! so a long context reused across decisions is read once. The server may
//! evict one at any time; a decision naming an evicted id is answered 409
//! ([`CompletionError::SegmentsMissing`]), and the facet, which holds the
//! content, forgets those ids, builds them again, and resends
//! ([`super::decide`]).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use cairn_domain::decision::SegmentSource;
use sha2::{Digest, Sha256};

use crate::interface::complete::{Complete, CompletionCall, CompletionError, CompletionWire};
use crate::interface::decide::DecideError;
use crate::wire::decisions::http::DecisionsEndpoint;
use crate::wire::systemone::segments::SegmentRequest;

/// How many ids are kept before the whole map is let go. Forgetting an id
/// costs one rebuild that the server may answer from its own cache, so a
/// bound with no eviction order is enough.
const MAX_ENTRIES: usize = 4096;

/// A segment as the server knows it: where it was built, for which model,
/// under which path, and its content's digest.
type Key = (String, String, String, [u8; 32]);

/// The segment ids built so far, shared by every decision a host makes.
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

    /// How many ids are held.
    pub fn len(&self) -> usize {
        self.ids
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Forget the ids of `sources` the server said it no longer holds, or
    /// every one of theirs when it named none.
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

/// The id of each of `sources`, in order: the ones already built from
/// `ids`, the rest built now, one POST each, and remembered. `timeout` is
/// asked before each POST, so a deadline that passes mid-way stops the
/// uploads still to come.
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
