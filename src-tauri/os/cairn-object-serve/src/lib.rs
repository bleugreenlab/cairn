//! Serving a commit's closure as an object fetch stream (see
//! [`cairn_common::executor_protocol::object_fetch_stream`]).
//!
//! The runner serves executors' object fetches from its project stores, and an
//! executor's object mirror serves its peers from its own; both answer through
//! the one [`Coalescer`] here. A [`PackSource`] is what a closure is built
//! from, and the coalescer is what turns a request into a stream: it builds
//! each distinct closure once, however many requesters ask for it at once,
//! caches the finished packs on disk, and streams each requester its own
//! records from them.

mod coalescer;
mod source;

#[cfg(test)]
mod tests;

use std::path::Path;
use std::time::Duration;

use axum::body::Bytes;
use cairn_common::executor_protocol::{
    object_fetch_stream, ObjectFetchFailure, ObjectFetchFailureClass, ObjectFetchFailureCode,
};
use sha2::{Digest, Sha256};

pub use coalescer::{
    AuthorizedFetch, BuildKey, BuildKind, Coalescer, CoalescerCounters, PackRequest, StreamOutcome,
    StreamResult, DEFAULT_IDLE_TTL,
};
pub use source::{GitDirPackSource, PackSource};

/// How many chunks of pack data wait between a stream and the network. A
/// stream blocks once they are full, so a slow requester slows only its own
/// stream rather than filling memory or holding up the build.
const FETCH_STREAM_CHANNEL_CHUNKS: usize = 4;
const FETCH_STREAM_CHUNK_BYTES: usize = 1024 * 1024;

/// An object fetch that has begun: the closure, as a fetch stream, fed one
/// chunk at a time. Dropping it (the requester went away) ends its stream,
/// and a build no other stream still wants is cancelled.
pub struct RunnerFetchStream {
    chunks: tokio::sync::mpsc::Receiver<Bytes>,
}

impl RunnerFetchStream {
    pub fn into_response(self) -> axum::response::Response {
        let body = futures_util::stream::unfold(self.chunks, |mut chunks| async move {
            chunks
                .recv()
                .await
                .map(|chunk| (Ok::<_, std::io::Error>(chunk), chunks))
        });
        let mut response = axum::response::Response::new(axum::body::Body::from_stream(body));
        response.headers_mut().insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static(object_fetch_stream::CONTENT_TYPE),
        );
        response
    }
}

/// The HTTP answer to a refused object request: the status its class names,
/// with the typed failure as the body, which is what the executor reads.
pub fn object_fetch_refusal(failure: &ObjectFetchFailure) -> axum::response::Response {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    let status = match failure.class {
        ObjectFetchFailureClass::Deterministic | ObjectFetchFailureClass::Integrity => {
            StatusCode::UNPROCESSABLE_ENTITY
        }
        ObjectFetchFailureClass::NotApplicable => StatusCode::CONFLICT,
        ObjectFetchFailureClass::Unavailable => StatusCode::NOT_FOUND,
        ObjectFetchFailureClass::Transient => StatusCode::SERVICE_UNAVAILABLE,
        ObjectFetchFailureClass::StaleAuthorization => StatusCode::FORBIDDEN,
    };
    (status, axum::Json(failure.clone())).into_response()
}

/// How old an entry in a fetch spool directory must be before a later build
/// removes it. Every build removes its own spool on every return, so an older
/// one was left by a process that died mid-build; a live build is never this
/// old, because the executor's whole-request deadline is ten minutes.
pub(crate) const STALE_FETCH_SCRATCH: Duration = Duration::from_secs(24 * 60 * 60);

/// Sweep `spools`, the directory builds spool their listings and candidate
/// packs under. It must hold nothing else: everything in it past
/// [`STALE_FETCH_SCRATCH`] is removed, so a coalescer's pack cache is never
/// placed beneath it.
fn reclaim_stale_fetch_scratch(spools: &Path) {
    reclaim_stale_entries(spools, STALE_FETCH_SCRATCH, "object fetch scratch", |_| {
        false
    });
}

/// Remove every entry of `dir` last modified more than `max_age` ago, other
/// than those `keep` claims. What a process tracks only in memory is orphaned
/// on disk when the process dies; an age past the tracking's own expiry is
/// what proves an entry orphaned, so this is safe beside live work.
pub fn reclaim_stale_entries(
    dir: &Path,
    max_age: Duration,
    what: &str,
    keep: impl Fn(&Path) -> bool,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let stale = entry
            .metadata()
            .and_then(|meta| meta.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age > max_age);
        if !stale || keep(&path) {
            continue;
        }
        let removed = if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            std::fs::remove_dir_all(&path)
        } else {
            std::fs::remove_file(&path)
        };
        if let Err(error) = removed {
            log::warn!("could not remove stale {what} {}: {error}", path.display());
        }
    }
}

/// The typed failure a bounded pack build ended in.
fn bounded_pack_failure(error: cairn_codec::transfer::BoundedPackError) -> ObjectFetchFailure {
    use cairn_codec::transfer::{BoundedPackError, LimitDimension};
    use cairn_common::executor_protocol::{
        OversizedObject, PackLimitDimension, PackLimitViolation,
    };
    match error {
        BoundedPackError::Oversized { object, violation } => ObjectFetchFailure::oversized_object(
            OversizedObject {
                oid: object.oid,
                kind: object.kind,
                path: object.path,
                canonical_bytes: object.canonical_bytes,
                packed_bytes: object.packed_bytes,
            },
            PackLimitViolation {
                dimension: match violation.dimension {
                    LimitDimension::PackBytes => PackLimitDimension::PackBytes,
                    LimitDimension::ObjectCount => PackLimitDimension::ObjectCount,
                    LimitDimension::InflatedBytes => PackLimitDimension::InflatedBytes,
                },
                actual: violation.actual,
                limit: violation.limit,
            },
        ),
        BoundedPackError::SourceMissing(message) => {
            ObjectFetchFailure::new(ObjectFetchFailureCode::SourceObjectsMissing, message)
        }
        BoundedPackError::Failed(message) | BoundedPackError::Stopped(message) => {
            ObjectFetchFailure::new(ObjectFetchFailureCode::PackConstruction, message)
        }
    }
}

/// The SHA-256 of a file's contents and its length.
fn sha256_file(path: &Path) -> Result<(String, u64), String> {
    let mut file =
        std::fs::File::open(path).map_err(|error| format!("reading cached pack: {error}"))?;
    let mut hasher = Sha256::new();
    let length = std::io::copy(&mut file, &mut hasher)
        .map_err(|error| format!("hashing cached pack: {error}"))?;
    Ok((hex::encode(hasher.finalize()), length))
}
