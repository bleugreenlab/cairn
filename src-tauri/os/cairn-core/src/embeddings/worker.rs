//! Async embedding worker.
//!
//! Drains `EmbedJob`s in small batches and routes them by variant:
//!
//! - `Event`: embed the text once, then use the resulting vector for up to two
//!   purposes before discarding it. First, a **vibe color** — only for agent
//!   content (`PositionKind::Agent`, or the legacy vibe-only replay path with no
//!   position metadata), persisted in `event_vibes`, skipped when no vibe
//!   axes are available. Second, **session position** — when the event
//!   carries `PositionMeta`, fold the vector into the in-memory `PositionEngine`:
//!   a per-session live position (persisted to `session_positions` each
//!   batch) and a per-node/chat summary (persisted to `resource_embeddings` on a
//!   coarse timer and on idle eviction). The vector itself is never persisted —
//!   only the color and the folded state.
//! - `ResetSpace`: the embedding space changed (see [`super::space`]); drop
//!   every in-memory position and centroid without flushing them.
//!
//! Folded state belongs to one vector space. A position or centroid is seeded
//! only from a stored row of the engine's space, and written only while that
//! is still the selected offer's space, so a switch never mixes two models
//! into one centroid.
//! - `Resource`: embed the text and persist the vector in `resource_embeddings`
//!   keyed by canonical cairn:// URI, for in-engine corpus recall. Independent
//!   of vibe centroids.
//! - `ResourceDelete`: remove the `resource_embeddings` row for a URI (no
//!   network call).
//!
//! Per-URI ordering is preserved because all variants flow through one channel.
//!
//! The per-turn embedding sweep behind search's semantic lane starts alongside
//! this worker (see `Orchestrator::start_embed_worker`) as a sibling task
//! rather than another arm of this loop: it walks history in bounded passes,
//! and this loop owes each incoming event its color and position fold promptly.
//! See [`super::turns`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::{interval, sleep, Duration, MissedTickBehavior};
use tracing::Instrument;

use super::embedder::{Corpus, Embed, EmbedFailure, Embedded, Lane, Purpose, VectorKey};
use super::position::{EvictionFlush, PositionConfig, PositionEngine, PositionKind, PositionMeta};
use super::queries;
use super::vector;
use super::vibes::VibeState;
use cairn_core_base::db::DbState;
use cairn_core_base::routing;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::LocalDb;

/// A unit of embedding work.
#[derive(Debug, Clone, PartialEq)]
pub enum EmbedJob {
    /// Embed event text. Color agent events; fold position when `position` is
    /// present; discard the vector.
    Event {
        event_id: String,
        text: String,
        /// Position metadata. `None` = vibe-only (legacy replay/recovery path):
        /// the event is colored but contributes nothing to session position,
        /// which avoids double-counting on re-embed.
        position: Option<PositionMeta>,
    },
    /// Embed a corpus resource and persist its vector under `uri`.
    Resource { uri: String, text: String },
    /// Canonical issue work owns its deduplication claim through persistence.
    Issue { request: Arc<IssueRequest> },
    /// Remove the persisted vector for `uri`.
    ResourceDelete { uri: String },
    /// The stores moved to another vector space: forget every position held.
    ResetSpace,
}

impl EmbedJob {
    /// Build a resource job from `uri` and `text`, choosing a delete when the
    /// text is empty or whitespace-only (e.g. a description cleared to blank).
    pub fn resource(uri: &str, text: String) -> Self {
        if text.trim().is_empty() {
            EmbedJob::ResourceDelete {
                uri: uri.to_string(),
            }
        } else {
            EmbedJob::Resource {
                uri: uri.to_string(),
                text,
            }
        }
    }
}

/// Issue requests queued or in flight, by URI and source hash, each with
/// whether anyone asked for it interactively.
#[derive(Debug, Default)]
struct IssueRequests {
    pending: HashMap<(String, String), Arc<AtomicBool>>,
}

/// Lifetime of one canonical issue request, independent of its readers' deadlines.
#[derive(Debug)]
pub struct IssueRequest {
    uri: String,
    text: String,
    hash: String,
    /// Asked for by a producer or a reader rather than only by the resource
    /// sweep. A sweep request that an interactive one coalesces into is
    /// raised, so the filing is not left in the background lane.
    interactive: Arc<AtomicBool>,
    requests: Arc<Mutex<IssueRequests>>,
}

impl PartialEq for IssueRequest {
    fn eq(&self, other: &Self) -> bool {
        self.uri == other.uri && self.hash == other.hash
    }
}

impl Drop for IssueRequest {
    fn drop(&mut self) {
        let mut requests = self.requests.lock().unwrap();
        requests
            .pending
            .remove(&(self.uri.clone(), self.hash.clone()));
    }
}

/// The single ingress for issue producers, sweep repairs and placement readers.
#[derive(Clone)]
pub struct EmbedSender {
    tx: tokio::sync::mpsc::UnboundedSender<EmbedJob>,
    requests: Arc<Mutex<IssueRequests>>,
}

impl EmbedSender {
    pub fn channel() -> (Self, UnboundedReceiver<EmbedJob>) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        (
            Self {
                tx,
                requests: Default::default(),
            },
            rx,
        )
    }

    /// Queue `job` for someone who is waiting on it: a producer's write, a
    /// filing's overlap check, a live event.
    pub fn send(&self, job: EmbedJob) -> Result<(), tokio::sync::mpsc::error::SendError<EmbedJob>> {
        self.enqueue(job, Lane::Interactive)
    }

    /// Queue `job` for the resource sweep, which nobody waits on.
    pub(crate) fn send_background(
        &self,
        job: EmbedJob,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<EmbedJob>> {
        self.enqueue(job, Lane::Background)
    }

    fn enqueue(
        &self,
        job: EmbedJob,
        lane: Lane,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<EmbedJob>> {
        let interactive = lane == Lane::Interactive;
        let job = match job {
            EmbedJob::Resource { uri, text } if super::resources::is_issue_uri(&uri) => {
                let hash = queries::resource_text_hash(&text);
                let mut requests = self.requests.lock().unwrap();
                let key = (uri.clone(), hash.clone());
                if let Some(queued) = requests.pending.get(&key) {
                    if interactive {
                        queued.store(true, Ordering::SeqCst);
                    }
                    return Ok(());
                }
                let flag = Arc::new(AtomicBool::new(interactive));
                requests.pending.insert(key, flag.clone());
                drop(requests);
                EmbedJob::Issue {
                    request: Arc::new(IssueRequest {
                        uri,
                        text,
                        hash,
                        interactive: flag,
                        requests: self.requests.clone(),
                    }),
                }
            }
            job => job,
        };
        self.tx.send(job)
    }
}

impl EmbedJob {
    /// Whether only the resource sweep is waiting on this job.
    fn is_background(&self) -> bool {
        matches!(self, EmbedJob::Issue { request } if !request.interactive.load(Ordering::SeqCst))
    }
}

const MAX_BATCH: usize = 64;
const DEBOUNCE_MS: u64 = 50;
/// How often to sweep for idle sessions and flush summary centroids.
const IDLE_CHECK_SECS: u64 = 30;
/// A session/owner untouched for this long is finalized and evicted.
const IDLE_TTL_SECS: u64 = 300;

/// Spawn the worker on the current tokio runtime. Exits when the channel closes.
///
/// `vibe_state` is optional: when absent, `Event` jobs are still embedded (and
/// still fold into session position) but not colored.
pub fn spawn_embed_worker(
    mut rx: UnboundedReceiver<EmbedJob>,
    embedder: Arc<dyn Embed>,
    dbs: Arc<DbState>,
    vibe_state: Option<Arc<VibeState>>,
    emitter: Arc<dyn EventEmitter>,
) {
    cairn_common::task::spawn(async move {
        let mut engine = PositionEngine::new(PositionConfig::default());
        let mut engine_generation = embedder.generation();
        let mut idle = interval(Duration::from_secs(IDLE_CHECK_SECS));
        idle.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                maybe_first = rx.recv() => {
                    let Some(first) = maybe_first else {
                        // Channel closed: final flush of all in-memory state.
                        if let Ok(_guard) = embedder.guard_generation(engine_generation).await {
                            let active = embedder.active(Corpus::Resources);
                            apply_flush(&dbs.local, engine.drain_all(), active.as_ref()).await;
                        }
                        break;
                    };
                    let mut batch = vec![first];
                    let mut closed = false;
                    let deadline = sleep(Duration::from_millis(DEBOUNCE_MS));
                    tokio::pin!(deadline);
                    while batch.len() < MAX_BATCH {
                        tokio::select! {
                            _ = &mut deadline => break,
                            maybe = rx.recv() => match maybe {
                                Some(job) => batch.push(job),
                                None => { closed = true; break; }
                            }
                        }
                    }
                    // The sweep's issue page goes in the background lane on a
                    // task of its own, so the events and filings behind it in
                    // the channel are not held for the whole page. It holds no
                    // position state, and an issue vector is written only for
                    // the text the issue still has, so order across the two
                    // does not matter.
                    let (background, batch): (Vec<_>, Vec<_>) =
                        batch.into_iter().partition(EmbedJob::is_background);
                    let generation = embedder.generation();
                    if !background.is_empty() {
                        let (embedder, dbs, vibe_state, emitter) =
                            (embedder.clone(), dbs.clone(), vibe_state.clone(), emitter.clone());
                        cairn_common::task::spawn(async move {
                            let mut unused = PositionEngine::new(PositionConfig::default());
                            process_batch(
                                embedder.as_ref(),
                                &dbs,
                                vibe_state.as_deref(),
                                &emitter,
                                &mut unused,
                                (Lane::Background, generation),
                                background,
                            )
                            .await;
                        });
                    }
                    let batch_size = batch.len();
                    if batch_size > 0 {
                        if generation != engine_generation {
                            engine = PositionEngine::new(PositionConfig::default());
                            engine_generation = generation;
                        }
                        process_batch(
                            embedder.as_ref(),
                            &dbs,
                            vibe_state.as_deref(),
                            &emitter,
                            &mut engine,
                            (Lane::Interactive, generation),
                            batch,
                        )
                            .instrument(
                                tracing::info_span!(target: "profiler", "embed_batch", size = batch_size),
                            )
                            .await;
                    }
                    if closed {
                        if let Ok(_guard) = embedder.guard_generation(engine_generation).await {
                            let active = embedder.active(Corpus::Resources);
                            apply_flush(&dbs.local, engine.drain_all(), active.as_ref()).await;
                        }
                        break;
                    }
                }
                _ = idle.tick() => {
                    // Finalize idle sessions/owners, then upsert summary
                    // centroids for still-active owners on this coarse cadence.
                    let Ok(_guard) = embedder.guard_generation(engine_generation).await else {
                        continue;
                    };
                    let active = embedder.active(Corpus::Resources);
                    apply_flush(
                        &dbs.local,
                        engine.evict_idle(Instant::now(), Duration::from_secs(IDLE_TTL_SECS)),
                        active.as_ref(),
                    )
                    .await;
                    let folded = engine.space();
                    let space = current_space(folded.as_ref(), active.as_ref());
                    upsert_owner_summaries(&dbs.local, engine.take_dirty_owners(), space).await;
                }
            }
        }
    });
}

/// A job that needs an embedding produced (Event or Resource).
enum EmbedTarget {
    Event {
        event_id: String,
        position: Option<PositionMeta>,
    },
    Resource {
        uri: String,
    },
    Issue {
        request: Arc<IssueRequest>,
    },
}

async fn issue_source_matches(dbs: &DbState, request: &IssueRequest) -> bool {
    use cairn_core_base::storage::RowExt;
    let Some(rest) = request.uri.strip_prefix("cairn://p/") else {
        return false;
    };
    let Some((key, number)) = rest.split_once('/') else {
        return false;
    };
    let Ok(number) = number.parse::<i64>() else {
        return false;
    };
    for db in dbs.all_dbs().await {
        let row = db.query_opt(
            "SELECT i.title,i.description FROM issues i JOIN projects p ON p.id=i.project_id WHERE p.key=?1 AND i.number=?2",
            (key.to_string(), number),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        ).await;
        match row {
            Ok(Some((title, description))) => {
                return super::resources::issue_embed_text(&title, description.as_deref())
                    == request.text
            }
            Ok(None) => {}
            Err(error) => {
                log::warn!(
                    "Failed to validate issue embedding source {}: {error}",
                    request.uri
                );
                return false;
            }
        }
    }
    false
}

async fn process_batch(
    embedder: &dyn Embed,
    dbs: &DbState,
    vibe_state: Option<&VibeState>,
    emitter: &Arc<dyn EventEmitter>,
    engine: &mut PositionEngine,
    (lane, generation): (Lane, u64),
    batch: Vec<EmbedJob>,
) {
    let db = dbs.local.as_ref();
    // Deletes need no embedding — apply them directly.
    let mut targets: Vec<EmbedTarget> = Vec::new();
    let mut texts: Vec<String> = Vec::new();
    for job in batch {
        match job {
            EmbedJob::ResetSpace => *engine = PositionEngine::new(PositionConfig::default()),
            EmbedJob::ResourceDelete { uri } => {
                for index in (0..targets.len()).rev() {
                    let cancelled = match &targets[index] {
                        EmbedTarget::Resource { uri: pending } => pending == &uri,
                        EmbedTarget::Issue { request } => request.uri == uri,
                        EmbedTarget::Event { .. } => false,
                    };
                    if cancelled {
                        targets.remove(index);
                        texts.remove(index);
                    }
                }
                if let Err(e) = queries::delete_resource_embedding_async(db, &uri).await {
                    log::warn!("Failed to delete resource embedding for {}: {}", uri, e);
                }
            }
            // Nothing to embed, and one blank text would refuse the batch.
            EmbedJob::Event { text, .. } | EmbedJob::Resource { text, .. }
                if text.trim().is_empty() => {}
            EmbedJob::Event {
                event_id,
                text,
                position,
            } => {
                targets.push(EmbedTarget::Event { event_id, position });
                texts.push(text);
            }
            EmbedJob::Issue { request } => {
                if !issue_source_matches(dbs, &request).await {
                    continue;
                }
                let active = embedder.active(Corpus::Resources);
                let stored = queries::get_resource_embedding_async(db, &request.uri).await;
                if let (Some(active), Ok(Some(row))) = (active, stored) {
                    if row.model == active.model
                        && row.dims > 0
                        && active.dims.is_none_or(|dims| dims as i32 == row.dims)
                        && row.text_hash.as_deref() == Some(request.hash.as_str())
                    {
                        continue;
                    }
                }
                texts.push(request.text.clone());
                targets.push(EmbedTarget::Issue { request });
            }
            EmbedJob::Resource { uri, text } => {
                targets.push(EmbedTarget::Resource { uri });
                texts.push(text);
            }
        }
    }

    if texts.is_empty() || embedder.generation() != generation {
        return;
    }

    let source_texts = texts.clone();
    match embedder
        .embed_at(
            generation,
            lane,
            Corpus::Resources,
            Purpose::Document,
            texts,
        )
        .await
    {
        Ok(Embedded {
            vectors,
            model,
            dims,
        }) => {
            let Ok(_guard) = embedder.guard_generation(generation).await else {
                return;
            };
            engine.note_space(&model, dims);
            let key = embedder.space().map(|space| VectorKey {
                model: super::vibes::axis_key(&space.provider, &model, Some(dims)),
                dims: Some(dims),
            });
            for ((target, vector), text) in
                targets.iter().zip(vectors.iter()).zip(source_texts.iter())
            {
                match target {
                    EmbedTarget::Event { event_id, position } => {
                        if should_color(position) {
                            if let (Some(vibe_state), Some(key)) = (vibe_state, &key) {
                                if let Some(assignment) =
                                    vibe_state.assign_one(event_id, key, vector)
                                {
                                    match persist_event_vibe_for_event(
                                        dbs,
                                        event_id,
                                        position.as_ref().map(|meta| meta.session_id.as_str()),
                                        &assignment.css_color,
                                        assignment.phase,
                                        assignment.friction,
                                        &model,
                                    )
                                    .await
                                    {
                                        Err(e) => {
                                            log::warn!(
                                                "Failed to persist vibe for {}: {}",
                                                event_id,
                                                e
                                            );
                                        }
                                        Ok(event_db) => {
                                            let (session_id, issue_id, thread_id) =
                                                match queries::skyline_scope_for_event_async(
                                                    &event_db, event_id,
                                                )
                                                .await
                                                {
                                                    Ok(scope) => scope,
                                                    Err(e) => {
                                                        log::warn!(
                                                        "Failed to resolve skyline scope for vibe {}: {}",
                                                        event_id,
                                                        e
                                                    );
                                                        (None, None, None)
                                                    }
                                                };
                                            let _ = emitter.emit(
                                                "db-change",
                                                serde_json::json!({
                                                    "table": "event_vibes",
                                                    "action": "upsert",
                                                    "eventId": event_id,
                                                    "event_id": event_id,
                                                    "sessionId": session_id,
                                                    "session_id": session_id,
                                                    "issueId": issue_id,
                                                    "issue_id": issue_id,
                                                    "threadId": thread_id,
                                                    "thread_id": thread_id,
                                                }),
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        // Fold into session position (live + summary).
                        if let Some(meta) = position {
                            fold_event(engine, db, meta, vector).await;
                        }
                        // Vector intentionally discarded after color + fold.
                    }
                    EmbedTarget::Issue { request } => {
                        if !issue_source_matches(dbs, request).await
                            || embedder.active(Corpus::Resources).is_none_or(|active| {
                                active.model != model
                                    || active.dims.is_some_and(|width| width != dims)
                            })
                        {
                            continue;
                        }
                        if let Err(error) = queries::upsert_resource_embedding_for_text_async(
                            db,
                            &request.uri,
                            &vector::to_bytes(vector),
                            &model,
                            dims as i32,
                            text,
                        )
                        .await
                        {
                            log::warn!(
                                "Failed to persist issue embedding for {}: {error}",
                                request.uri
                            );
                        }
                    }
                    EmbedTarget::Resource { uri } => {
                        let bytes = vector::to_bytes(vector);
                        if let Err(e) = queries::upsert_resource_embedding_for_text_async(
                            db,
                            uri,
                            &bytes,
                            &model,
                            dims as i32,
                            text,
                        )
                        .await
                        {
                            log::warn!("Failed to persist resource embedding for {}: {}", uri, e);
                        }
                    }
                }
            }

            // Flush live positions touched this batch (naturally debounced by
            // the batch cadence). Summary centroids flush on the coarser timer.
            let space = (model.clone(), dims);
            for (session_id, pos) in engine.take_dirty_sessions() {
                persist_current_pos(db, &session_id, &pos, &space).await;
            }
        }
        // Not configured: colors stay neutral, vectors unwritten, and no
        // position is built (nothing to fold).
        Err(EmbedFailure::Unconfigured | EmbedFailure::Superseded) => {}
        // The gate has logged the outage once; this batch is dropped.
        Err(
            failure @ (EmbedFailure::Paused { .. }
            | EmbedFailure::Failed(_)
            | EmbedFailure::NotReady(_)
            | EmbedFailure::TimedOut(_)),
        ) => {
            log::debug!(
                "embed: dropped a batch of {} job(s): {failure}",
                targets.len()
            );
        }
        Err(failure @ EmbedFailure::Rejected(_)) => {
            log::warn!(
                "embed: a batch of {} job(s) was refused: {failure}",
                targets.len()
            );
        }
    }
}

/// Color agent content and user turns (plus the legacy vibe-only replay path
/// with no metadata); never color change signals.
fn should_color(position: &Option<PositionMeta>) -> bool {
    position
        .as_ref()
        .map(|meta| matches!(meta.kind, PositionKind::Agent | PositionKind::User))
        .unwrap_or(true)
}

async fn persist_event_vibe_for_event(
    dbs: &DbState,
    event_id: &str,
    session_id: Option<&str>,
    css_color: &str,
    phase: f32,
    friction: f32,
    model: &str,
) -> Result<Arc<LocalDb>, String> {
    let event_db = routing::owning_db_for_event(dbs, event_id)
        .await
        .map_err(|e| e.to_string())?;
    queries::upsert_event_vibe_async(
        &event_db, event_id, session_id, css_color, phase, friction, model,
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(event_db)
}

/// Fold one event vector into the engine, lazily registering the session on
/// first sight. Registration resolves the owning node/chat URI and seeds the
/// live position from any persisted position — one code path covering both
/// fresh start (no persisted position) and resume (position reloaded rather
/// than rebuilt). The owner summary is reloaded from its own persisted raw sum
/// so idle gaps and restarts resume the running mean instead of resetting it.
/// Both seeds are taken only from rows of the engine's space; a row from
/// another is ignored, and overwritten by the next flush.
///
/// A transient error resolving the owner skips this event (it will retry on the
/// next one) rather than caching a `None` owner for the session's lifetime,
/// which would permanently disable its summary.
async fn fold_event(
    engine: &mut PositionEngine,
    db: &LocalDb,
    meta: &PositionMeta,
    vector: &[f32],
) {
    let now = Instant::now();
    let Some((model, dims)) = engine.space() else {
        return;
    };
    if !engine.has_session(&meta.session_id) {
        let owner_uri = match queries::resolve_session_owner_uri_async(db, &meta.session_id).await {
            Ok(uri) => uri,
            Err(e) => {
                log::warn!(
                    "position: owner resolution failed for {} ({}); will retry",
                    meta.session_id,
                    e
                );
                return;
            }
        };
        let seed = queries::get_session_position_async(db, &meta.session_id, &model, dims)
            .await
            .ok()
            .flatten()
            .map(|bytes| vector::from_bytes(&bytes));
        // Reload the owner's accumulated summary on first sight (idle eviction
        // or restart cleared it from memory) so its history is not lost. A
        // transient read error here defers the event (retry next) rather than
        // starting the accumulator empty — which would later upsert a partial
        // history over the good persisted sum (the same corruption as a reset).
        // Ok(None) is the legitimate "no prior summary yet" case.
        if let Some(uri) = owner_uri.as_deref() {
            if !engine.has_owner(uri) {
                match queries::get_resource_embedding_async(db, uri).await {
                    Ok(Some(record)) if record.model == model && record.dims == dims as i32 => {
                        engine.seed_owner(uri, vector::from_bytes(&record.embedding), now);
                    }
                    // Absent, or another space's: the summary starts afresh.
                    Ok(_) => {}
                    Err(e) => {
                        log::warn!(
                            "position: summary reload failed for {} ({}); will retry",
                            uri,
                            e
                        );
                        return;
                    }
                }
            }
        }
        engine.register_session(&meta.session_id, owner_uri, seed, now);
    }
    engine.fold(&meta.session_id, vector, meta.weight, now);
}

/// The engine's space, when it is still the selected offer's: state folded
/// in a space the stores have since left is not written back.
fn current_space<'a>(
    space: Option<&'a (String, u32)>,
    active: Option<&VectorKey>,
) -> Option<&'a (String, u32)> {
    let (model, dims) = space?;
    let active = active?;
    (active.model == *model && active.dims.is_none_or(|width| width == *dims))
        .then_some(space)
        .flatten()
}

/// Persist the flushed sessions and owner centroids from an eviction/drain,
/// when they are of the selected offer's space (`active`).
async fn apply_flush(db: &LocalDb, flush: EvictionFlush, active: Option<&VectorKey>) {
    let Some(space) = current_space(flush.space.as_ref(), active) else {
        return;
    };
    for (session_id, pos) in flush.sessions {
        persist_current_pos(db, &session_id, &pos, space).await;
    }
    upsert_owner_summaries(db, flush.owners, Some(space)).await;
}

async fn persist_current_pos(db: &LocalDb, session_id: &str, pos: &[f32], space: &(String, u32)) {
    if pos.is_empty() {
        return;
    }
    let bytes = vector::to_bytes(pos);
    if let Err(e) =
        queries::set_session_position_async(db, session_id, &bytes, &space.0, space.1).await
    {
        log::warn!("Failed to persist the position of {}: {}", session_id, e);
    }
}

/// Store owner centroids under `space`, the `(model, dims)` of the vectors
/// folded into them. With no space known nothing was folded, so there is
/// nothing new to store.
async fn upsert_owner_summaries(
    db: &LocalDb,
    owners: Vec<(String, Vec<f32>)>,
    space: Option<&(String, u32)>,
) {
    let Some((model, dims)) = space else {
        return;
    };
    for (uri, summary) in owners {
        if summary.is_empty() {
            continue;
        }
        let bytes = vector::to_bytes(&summary);
        if let Err(e) =
            queries::upsert_resource_embedding_async(db, &uri, &bytes, model, *dims as i32).await
        {
            log::warn!("Failed to persist summary centroid for {}: {}", uri, e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn issue_requests_coalesce_until_completion_and_release_failed_work() {
        let (sender, mut rx) = EmbedSender::channel();
        let job = || EmbedJob::resource("cairn://p/proj/1", "title\\nbody".into());
        sender.send(job()).unwrap();
        sender.send(job()).unwrap();
        let first = rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err());
        sender.send(job()).unwrap();
        assert!(rx.try_recv().is_err());
        drop(first);
        sender.send(job()).unwrap();
        assert!(rx.try_recv().is_ok());
        assert!(sender.requests.lock().unwrap().pending.is_empty());
    }

    #[test]
    fn a_filing_raises_the_sweeps_queued_request_out_of_the_background() {
        let (sender, mut rx) = EmbedSender::channel();
        let job = || EmbedJob::resource("cairn://p/proj/1", "title\nbody".into());
        sender.send_background(job()).unwrap();
        let queued = rx.try_recv().unwrap();
        assert!(queued.is_background());
        sender.send(job()).unwrap();
        assert!(rx.try_recv().is_err(), "coalesced into the queued request");
        assert!(!queued.is_background());
    }

    #[test]
    fn resource_job_for_nonempty_text() {
        let job = EmbedJob::resource("cairn://p/proj/1", "hello".to_string());
        assert_eq!(
            job,
            EmbedJob::Resource {
                uri: "cairn://p/proj/1".to_string(),
                text: "hello".to_string(),
            }
        );
    }

    #[test]
    fn resource_job_whitespace_text_becomes_delete() {
        assert_eq!(
            EmbedJob::resource("cairn://skills/x", "  \n\t ".to_string()),
            EmbedJob::ResourceDelete {
                uri: "cairn://skills/x".to_string(),
            }
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_job_reaches_the_provider_within_the_text_budget() {
        use crate::embeddings::embedder::stub::ScriptedSource;
        use crate::embeddings::EMBED_TEXT_BUDGET;
        use cairn_core_base::storage::{RowExt, SearchIndex};

        let local =
            Arc::new(cairn_core_base::storage::migrated_test_db("worker-text-caps.db").await);
        let index =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let dbs = DbState::new(local.clone(), index);
        let emitter: Arc<dyn EventEmitter> =
            Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
        let source = ScriptedSource::new("worker-text-caps");
        source.answer(vec![Ok(())]);
        let embedder = source.embedder();

        // A 130,000-character artifact of two-byte characters, a 50,000-character
        // event, and a blank event that would otherwise refuse the batch.
        let artifact = "é".repeat(130_000);
        let event = "x".repeat(50_000);
        let removed = "cairn://skills/deleted";
        queries::upsert_resource_embedding_async(&local, removed, &[], "cohere-embed-v4", 0)
            .await
            .unwrap();
        let batch = vec![
            EmbedJob::resource(removed, "no longer exists".into()),
            EmbedJob::resource(removed, String::new()),
            EmbedJob::Resource {
                uri: "cairn://p/proj/1/1/builder/artifact".into(),
                text: artifact,
            },
            EmbedJob::Event {
                event_id: "event-1".into(),
                text: event,
                position: None,
            },
            EmbedJob::Event {
                event_id: "event-2".into(),
                text: "  ".into(),
                position: None,
            },
        ];
        let mut engine = PositionEngine::new(PositionConfig::default());
        process_batch(
            &embedder,
            &dbs,
            None,
            &emitter,
            &mut engine,
            (Lane::Interactive, embedder.generation()),
            batch,
        )
        .await;

        let sent = source.sent();
        assert_eq!(sent.len(), 1);
        let texts = &sent[0].texts;
        assert_eq!(
            texts.len(),
            2,
            "blank events and deleted resources are not sent"
        );
        assert!(queries::get_resource_embedding_async(&local, removed)
            .await
            .unwrap()
            .is_none());
        assert_eq!(texts[0], "é".repeat(EMBED_TEXT_BUDGET / 2));
        assert_eq!(texts[1].len(), EMBED_TEXT_BUDGET);
        assert!(texts.iter().all(|text| text.len() <= EMBED_TEXT_BUDGET));
        let stored = local
            .query_one(
                "SELECT model, dims FROM resource_embeddings
                  WHERE uri = 'cairn://p/proj/1/1/builder/artifact'",
                (),
                |row| Ok((row.text(0)?, row.i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(stored, ("cohere-embed-v4".to_string(), 3));
        let row =
            queries::get_resource_embedding_async(&local, "cairn://p/proj/1/1/builder/artifact")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            row.text_hash,
            Some(queries::resource_text_hash(&"é".repeat(130_000)))
        );
    }
}
