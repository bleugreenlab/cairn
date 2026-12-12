//! The `search_reads` record: one row per ranked read of a search resource,
//! saying where its time went.
//!
//! A ranked read passes through phases: the text lane, then (blended) the
//! query embed, the resident vectors, the scan, resolving each turn's
//! coordinates and excerpt, and the fusion. [`SearchTiming`] collects each
//! phase's milliseconds as the read runs, and [`record`] writes the row once
//! the page is rendered.
//!
//! The row names no project and holds no query text: it records how long a
//! search took, never what was searched for. The write is spawned and never
//! awaited, so a failed write costs a log line and never a search.

use std::sync::Arc;
use std::time::Instant;

use cairn_db::turso::Value;

use crate::embeddings::turns::{elapsed_ms, LaneTiming};
use crate::storage::{DbResult, LocalDb};

/// The decline recorded when the read's filters (`role=`, `in=title`) are
/// ones the semantic lane cannot express, so it never ran.
pub(crate) const FILTERED: &str = "filtered";

/// Where one ranked read spent its time. A phase the read never reached
/// stays `None`.
#[derive(Debug, Clone)]
pub(crate) struct SearchTiming {
    started: Instant,
    pub lexical_ms: Option<u64>,
    /// From the read's start until the query was handed to the embedder:
    /// what the embed waited behind.
    pub embed_wait_ms: Option<u64>,
    pub embed_ms: Option<u64>,
    pub vector_load_ms: Option<u64>,
    pub scan_ms: Option<u64>,
    /// Resolving the semantic hits' coordinates and excerpts.
    pub resolve_ms: Option<u64>,
    /// Turning both lanes' hits into places and fusing them.
    pub fuse_ms: Option<u64>,
    pub cold: bool,
    pub background_in_flight: bool,
    /// Why the semantic lane gave nothing, when it could tell.
    pub decline: Option<&'static str>,
}

impl SearchTiming {
    /// A read that started at `started`.
    pub(crate) fn starting_at(started: Instant) -> Self {
        Self {
            started,
            lexical_ms: None,
            embed_wait_ms: None,
            embed_ms: None,
            vector_load_ms: None,
            scan_ms: None,
            resolve_ms: None,
            fuse_ms: None,
            cold: false,
            background_in_flight: false,
            decline: None,
        }
    }

    /// Take the semantic lane's phases.
    pub(crate) fn absorb(&mut self, lane: &LaneTiming) {
        self.embed_wait_ms = lane.embed_started.map(|sent| {
            u64::try_from(sent.saturating_duration_since(self.started).as_millis())
                .unwrap_or(u64::MAX)
        });
        self.embed_ms = lane.embed_ms;
        self.vector_load_ms = lane.vector_load_ms;
        self.scan_ms = lane.scan_ms;
        self.cold = lane.cold;
        self.background_in_flight = lane.background_in_flight;
        self.decline = lane.decline.map(|decline| decline.as_str());
    }

    /// Milliseconds since the read started.
    pub(crate) fn total_ms(&self) -> u64 {
        elapsed_ms(self.started)
    }
}

/// Whether the semantic lane was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Blended,
    Lexical,
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Blended => "blended",
            Self::Lexical => "lexical",
        }
    }
}

/// One `search_reads` row.
#[derive(Debug, Clone)]
pub(crate) struct SearchRead {
    /// Unix milliseconds.
    pub created_at: i64,
    /// `workspace`, `project`, `thread` or `issue`.
    pub scope_kind: &'static str,
    pub mode: Mode,
    pub timing: SearchTiming,
    pub total_ms: u64,
    /// The places the read ranked, before paging.
    pub hits: usize,
    /// [`caller_of`] the reading run.
    pub caller: Option<String>,
}

/// An opaque handle on the run a read came from: the first 16 hex digits of
/// its id's SHA-256. It tells one caller's reads apart from another's, so a
/// bench can take exactly its own rows, without the row naming the run (or,
/// through it, the project). A read with no run has no caller.
pub(crate) fn caller_of(run_id: Option<&str>) -> Option<String> {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(run_id?.as_bytes());
    Some(
        digest[..8]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    )
}

/// Write `read` off the caller's path.
pub(crate) fn record(db: Arc<LocalDb>, read: SearchRead) {
    cairn_common::task::spawn(async move {
        if let Err(error) = insert(&db, &read).await {
            log::debug!("search: recording a search read failed: {error}");
        }
    });
}

async fn insert(db: &LocalDb, read: &SearchRead) -> DbResult<()> {
    let ms = |value: Option<u64>| {
        value.map_or(Value::Null, |ms| {
            Value::Integer(i64::try_from(ms).unwrap_or(i64::MAX))
        })
    };
    let timing = &read.timing;
    let params: Vec<Value> = vec![
        Value::Integer(read.created_at),
        Value::Text(read.scope_kind.to_string()),
        Value::Text(read.mode.as_str().to_string()),
        ms(timing.lexical_ms),
        ms(timing.embed_wait_ms),
        ms(timing.embed_ms),
        ms(timing.vector_load_ms),
        ms(timing.scan_ms),
        ms(timing.resolve_ms),
        ms(timing.fuse_ms),
        ms(Some(read.total_ms)),
        Value::Integer(i64::from(timing.cold)),
        Value::Integer(i64::from(timing.background_in_flight)),
        timing
            .decline
            .map_or(Value::Null, |decline| Value::Text(decline.to_string())),
        Value::Integer(i64::try_from(read.hits).unwrap_or(i64::MAX)),
        read.caller.clone().map_or(Value::Null, Value::Text),
    ];
    db.execute(
        "INSERT INTO search_reads (created_at, scope_kind, mode, lexical_ms, embed_wait_ms, \
         embed_ms, vector_load_ms, scan_ms, resolve_ms, fuse_ms, total_ms, cold, \
         background_in_flight, decline, hits, caller) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
        params,
    )
    .await
    .map(drop)
}

/// Unix milliseconds now.
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}
