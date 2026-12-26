use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::{mpsc::UnboundedReceiver, Notify};
use tokio::time::{interval, sleep_until, Duration, MissedTickBehavior};

#[cfg(test)]
use super::embedder::Purpose;
use super::embedder::{Corpus, Embed, EmbedFailure, Embedded, Lane, VectorKey};
use super::position::{EvictionFlush, PositionConfig, PositionEngine, PositionKind, PositionMeta};
use super::queries;
use super::vector;
use super::vibes::VibeState;
use super::visibility::SessionVisibility;

mod pending;
#[cfg(test)]
mod persisted_vibe_bench;

use cairn_core_base::db::DbState;
use cairn_core_base::routing;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::LocalDb;
use pending::{Pending, PendingBatch};

#[derive(Debug, Clone, PartialEq)]
pub enum EmbedJob {
    Event {
        session_id: String,
        event_id: String,
        text: String,
        position: Option<PositionMeta>,
    },
    Resource {
        uri: String,
        text: String,
    },
    Issue {
        request: Arc<IssueRequest>,
    },
    ResourceDelete {
        uri: String,
    },
    ResetSpace,
}

impl EmbedJob {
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

#[derive(Debug, Default)]
struct IssueRequests {
    pending: HashMap<(String, String), Arc<AtomicBool>>,
}

#[derive(Debug)]
pub struct IssueRequest {
    uri: String,
    text: String,
    hash: String,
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
        let key = (self.uri.clone(), self.hash.clone());
        if requests
            .pending
            .get(&key)
            .is_some_and(|flag| Arc::ptr_eq(flag, &self.interactive))
        {
            requests.pending.remove(&key);
        }
    }
}

#[derive(Clone)]
pub struct EmbedSender {
    tx: tokio::sync::mpsc::UnboundedSender<EmbedJob>,
    requests: Arc<Mutex<IssueRequests>>,
    promotions: tokio::sync::mpsc::UnboundedSender<Arc<AtomicBool>>,
    shutdown: Arc<Notify>,
}

pub struct EmbedReceiver {
    pub(super) jobs: UnboundedReceiver<EmbedJob>,
    promotions: UnboundedReceiver<Arc<AtomicBool>>,
    shutdown: Arc<Notify>,
}

impl EmbedSender {
    pub fn channel() -> (Self, EmbedReceiver) {
        let (tx, jobs) = tokio::sync::mpsc::unbounded_channel();
        let (promote, promotions) = tokio::sync::mpsc::unbounded_channel();
        let shutdown = Arc::new(Notify::new());
        (
            Self {
                tx,
                requests: Default::default(),
                promotions: promote,
                shutdown: shutdown.clone(),
            },
            EmbedReceiver {
                jobs,
                promotions,
                shutdown,
            },
        )
    }

    pub(crate) fn close(&self) {
        self.shutdown.notify_one();
    }

    pub fn send(&self, job: EmbedJob) -> Result<(), tokio::sync::mpsc::error::SendError<EmbedJob>> {
        self.enqueue(job, Lane::Interactive)
    }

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
                    if interactive && !queued.swap(true, Ordering::SeqCst) {
                        let _ = self.promotions.send(queued.clone());
                    }
                    return Ok(());
                }
                let flag = Arc::new(AtomicBool::new(interactive));
                requests.pending.insert(key, flag.clone());
                return self.tx.send(EmbedJob::Issue {
                    request: Arc::new(IssueRequest {
                        uri,
                        text,
                        hash,
                        interactive: flag,
                        requests: self.requests.clone(),
                    }),
                });
            }
            EmbedJob::ResourceDelete { ref uri } => {
                let mut requests = self.requests.lock().unwrap();
                requests
                    .pending
                    .retain(|(pending_uri, _), _| pending_uri != uri);
                return self.tx.send(job);
            }
            job => job,
        };
        self.tx.send(job)
    }
}

impl EmbedJob {
    fn request_text(&self) -> Option<&str> {
        match self {
            Self::Event { text, .. } | Self::Resource { text, .. } => Some(text),
            Self::Issue { request } => Some(&request.text),
            Self::ResetSpace | Self::ResourceDelete { .. } => None,
        }
    }

    fn is_background(&self) -> bool {
        matches!(self, EmbedJob::Issue { request } if !request.interactive.load(Ordering::SeqCst))
    }
}

const MAX_BATCH: usize = 64;
const DEBOUNCE_MS: u64 = 50;
const IDLE_CHECK_SECS: u64 = 30;
const IDLE_TTL_SECS: u64 = 300;

pub fn spawn_embed_worker(
    EmbedReceiver {
        mut jobs,
        mut promotions,
        shutdown,
    }: EmbedReceiver,
    embedder: Arc<dyn Embed>,
    dbs: Arc<DbState>,
    vibe_state: Option<Arc<VibeState>>,
    emitter: Arc<dyn EventEmitter>,
    visibility: &SessionVisibility,
) -> tokio::task::JoinHandle<()> {
    let mut visibility = visibility.subscribe();
    cairn_common::task::spawn(async move {
        let mut engine = PositionEngine::new(PositionConfig::default());
        let mut engine_generation = embedder.generation();
        let mut idle = interval(Duration::from_secs(IDLE_CHECK_SECS));
        idle.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut pending = Pending::default();
        let mut calls = tokio::task::JoinSet::new();
        let mut interactive = false;
        let mut background = false;
        let mut closed = false;
        let mut visibility_closed = false;
        let mut promotions_closed = false;
        let mut burst = None;

        loop {
            closed |= jobs.is_closed();
            for _ in 0..MAX_BATCH {
                if closed {
                    break;
                }
                match jobs.try_recv() {
                    Ok(job) => pending.push(job),
                    Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                        closed = true;
                        break;
                    }
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
                }
            }
            for _ in 0..MAX_BATCH {
                if let Ok(flag) = promotions.try_recv() {
                    pending.promote_issue(&flag);
                } else {
                    break;
                }
            }
            let generation = embedder.generation();
            if generation != engine_generation {
                engine = PositionEngine::new(PositionConfig::default());
                engine_generation = generation;
            }
            if let Some(fence) = pending.pop_fence() {
                prepare_batch(embedder.as_ref(), &dbs, &mut engine, vec![fence]).await;
                continue;
            }
            if closed && calls.is_empty() {
                if let Ok(_guard) = embedder.guard_generation(engine_generation).await {
                    let active = embedder.active(Corpus::Resources);
                    apply_flush(&dbs.local, engine.drain_all(), active.as_ref()).await;
                }
                break;
            }

            let visible = visibility.borrow_and_update().clone();
            let has_interactive = !closed && pending.has_interactive(&visible);
            let deadline = if has_interactive && !interactive {
                Some(*burst.get_or_insert_with(|| {
                    tokio::time::Instant::now() + Duration::from_millis(DEBOUNCE_MS)
                }))
            } else {
                burst = None;
                None
            };
            let waiting = deadline.is_some_and(|at| !closed && at > tokio::time::Instant::now());
            let next_lane = if has_interactive && !interactive && !waiting {
                Some(Lane::Interactive)
            } else if !closed && !has_interactive && !background && pending.has_background() {
                Some(Lane::Background)
            } else {
                None
            };

            tokio::select! {
                biased;
                result = calls.join_next(), if !calls.is_empty() => {
                    let (lane, generation, reservation, result) = result
                        .expect("in-flight embedding call")
                        .expect("embedding preparation task");
                    if let Some(result) = result {
                        apply_batch(
                            embedder.as_ref(), &dbs, vibe_state.as_deref(), &emitter,
                            &mut engine, generation, result,
                        ).await;
                    }
                    pending.complete(reservation);
                    match lane {
                        Lane::Interactive => interactive = false,
                        Lane::Background => background = false,
                    }
                }
                changed = visibility.changed(), if !visibility_closed => {
                    visibility_closed = changed.is_err();
                }
                _ = idle.tick() => {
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
                _ = shutdown.notified(), if !closed => {
                    jobs.close();
                    closed = true;
                }
                promotion = promotions.recv(), if !promotions_closed => match promotion {
                    Some(flag) => pending.promote_issue(&flag),
                    None => promotions_closed = true,
                },
                slot = async { embedder.admit_document(next_lane.unwrap()).await }, if next_lane.is_some() => {
                    let lane = next_lane.unwrap();
                    let visible = visibility.borrow_and_update().clone();
                    if lane == Lane::Background && pending.has_interactive(&visible) {
                        continue;
                    }
                    let Some(PendingBatch { jobs, reservation }) =
                        take_document_range(&mut pending, embedder.as_ref(), lane, &visible)
                    else {
                        continue;
                    };
                    match lane {
                        Lane::Interactive => {
                            interactive = true;
                            burst = None;
                        }
                        Lane::Background => background = true,
                    }
                    let embedder = embedder.clone();
                    let dbs = dbs.clone();
                    calls.spawn(async move {
                        let (targets, texts) = prepare_documents(embedder.as_ref(), &dbs, jobs).await;
                        let result = if texts.is_empty() {
                            None
                        } else {
                            let result = embedder
                                .embed_document_range(generation, lane, slot, texts.clone())
                                .await;
                            Some((targets, texts, result))
                        };
                        (lane, generation, reservation, result)
                    });
                }
                _ = async { sleep_until(deadline.unwrap()).await }, if waiting => {}
                job = jobs.recv(), if !closed => match job {
                    Some(job) => pending.push(job),
                    None => closed = true,
                }
            }
        }
    })
}

fn take_document_range(
    pending: &mut Pending,
    embedder: &dyn Embed,
    lane: Lane,
    visible: &HashSet<String>,
) -> Option<PendingBatch> {
    let mut texts = Vec::new();
    let limit = if lane == Lane::Background {
        8
    } else {
        MAX_BATCH
    };
    pending.take_batch_while(lane, visible, limit, |job| {
        let Some(text) = job.request_text().filter(|text| !text.trim().is_empty()) else {
            return true;
        };
        texts.push(text.to_owned());
        texts.len() == 1 || embedder.document_prefix_len(&texts) == texts.len()
    })
}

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

#[cfg(test)]
async fn process_batch(
    embedder: &dyn Embed,
    dbs: &DbState,
    vibe_state: Option<&VibeState>,
    emitter: &Arc<dyn EventEmitter>,
    engine: &mut PositionEngine,
    (lane, generation): (Lane, u64),
    batch: Vec<EmbedJob>,
) {
    let (targets, texts) = prepare_batch(embedder, dbs, engine, batch).await;
    if texts.is_empty() || embedder.generation() != generation {
        return;
    }
    let result = embedder
        .embed_at(
            generation,
            lane,
            Corpus::Resources,
            Purpose::Document,
            texts.clone(),
        )
        .await;
    apply_batch(
        embedder,
        dbs,
        vibe_state,
        emitter,
        engine,
        generation,
        (targets, texts, result),
    )
    .await;
}

async fn prepare_batch(
    embedder: &dyn Embed,
    dbs: &DbState,
    engine: &mut PositionEngine,
    batch: Vec<EmbedJob>,
) -> (Vec<EmbedTarget>, Vec<String>) {
    prepare_targets(embedder, dbs, Some(engine), batch).await
}

async fn prepare_documents(
    embedder: &dyn Embed,
    dbs: &DbState,
    batch: Vec<EmbedJob>,
) -> (Vec<EmbedTarget>, Vec<String>) {
    prepare_targets(embedder, dbs, None, batch).await
}

async fn prepare_targets(
    embedder: &dyn Embed,
    dbs: &DbState,
    mut engine: Option<&mut PositionEngine>,
    batch: Vec<EmbedJob>,
) -> (Vec<EmbedTarget>, Vec<String>) {
    let db = dbs.local.as_ref();
    let mut targets: Vec<EmbedTarget> = Vec::new();
    let mut texts: Vec<String> = Vec::new();
    for job in batch {
        match job {
            EmbedJob::ResetSpace => {
                *engine
                    .as_deref_mut()
                    .expect("reset fence outside document inference") =
                    PositionEngine::new(PositionConfig::default());
            }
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
            EmbedJob::Event { text, .. } | EmbedJob::Resource { text, .. }
                if text.trim().is_empty() => {}
            EmbedJob::Event {
                event_id,
                text,
                position,
                ..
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

    (targets, texts)
}

async fn apply_batch(
    embedder: &dyn Embed,
    dbs: &DbState,
    vibe_state: Option<&VibeState>,
    emitter: &Arc<dyn EventEmitter>,
    engine: &mut PositionEngine,
    generation: u64,
    (targets, source_texts, result): (
        Vec<EmbedTarget>,
        Vec<String>,
        Result<Embedded, EmbedFailure>,
    ),
) {
    let db = dbs.local.as_ref();
    match result {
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
                                            let (session_id, issue_id, thread_id, job_id) =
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
                                                        (None, None, None, None)
                                                    }
                                                };
                                            let _ = emitter.emit(
                                                "db-change",
                                                serde_json::json!({
                                                    "table": "event_vibes",
                                                    "action": "upsert",
                                                    "eventId": event_id,
                                                    "event_id": event_id,
                                                    "jobId": job_id,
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
                        if let Some(meta) = position {
                            fold_event(engine, db, meta, vector).await;
                        }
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

            let space = (model.clone(), dims);
            for (session_id, pos) in engine.take_dirty_sessions() {
                persist_current_pos(db, &session_id, &pos, &space).await;
            }
        }
        Err(EmbedFailure::Unconfigured | EmbedFailure::Superseded) => {}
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
        // WHY: Treating a reload error as an empty centroid would overwrite the persisted history on flush.
        if let Some(uri) = owner_uri.as_deref() {
            if !engine.has_owner(uri) {
                match queries::get_resource_embedding_async(db, uri).await {
                    Ok(Some(record)) if record.model == model && record.dims == dims as i32 => {
                        engine.seed_owner(uri, vector::from_bytes(&record.embedding), now);
                    }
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

    #[tokio::test(flavor = "current_thread")]
    async fn promotion_dispatches_beside_background_and_shutdown_settles_started_calls() {
        use crate::embeddings::embedder::{stub::StubEmbed, EmbedGate, LaneSlot};
        use tokio::sync::{mpsc, oneshot};

        struct Provider {
            gate: Arc<EmbedGate>,
            call: mpsc::UnboundedSender<(Lane, Vec<String>, oneshot::Sender<()>)>,
            stub: StubEmbed,
        }

        #[async_trait::async_trait]
        impl Embed for Provider {
            async fn embed(
                &self,
                lane: Lane,
                corpus: Corpus,
                purpose: Purpose,
                texts: Vec<String>,
            ) -> Result<Embedded, EmbedFailure> {
                self.stub.embed(lane, corpus, purpose, texts).await
            }

            async fn admit_document(&self, lane: Lane) -> Option<LaneSlot> {
                Some(self.gate.admit(lane).await)
            }

            fn document_prefix_len(&self, texts: &[String]) -> usize {
                texts.len().min(1)
            }

            async fn embed_document_range(
                &self,
                _generation: u64,
                lane: Lane,
                slot: Option<LaneSlot>,
                texts: Vec<String>,
            ) -> Result<Embedded, EmbedFailure> {
                let _slot = slot.expect("worker admits once");
                let (reply, release) = oneshot::channel();
                self.call.send((lane, texts.clone(), reply)).unwrap();
                release.await.unwrap();
                self.embed(lane, Corpus::Resources, Purpose::Document, texts)
                    .await
            }

            fn active(&self, corpus: Corpus) -> Option<VectorKey> {
                self.stub.active(corpus)
            }

            fn space(&self) -> Option<super::super::EmbedSpace> {
                self.stub.space()
            }

            fn ready(&self) -> bool {
                self.stub.ready()
            }

            fn health(&self) -> super::super::EmbedHealth {
                self.stub.health()
            }

            fn reset_health(&self) {
                self.stub.reset_health();
            }
        }

        let db = Arc::new(cairn_core_base::storage::migrated_test_db("worker-promotion.db").await);
        let index = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                tempfile::tempdir().unwrap().keep(),
            )
            .unwrap(),
        );
        let dbs = Arc::new(DbState::new(db, index));
        let emitter = Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
        let (call, mut calls) = mpsc::unbounded_channel();
        let provider = Arc::new(Provider {
            gate: Default::default(),
            call,
            stub: StubEmbed::new("test", 3),
        });
        let visibility = SessionVisibility::default();
        let mut owner = visibility.open();
        let (sender, rx) = EmbedSender::channel();
        for (session, text) in [("a", "first"), ("a", "second"), ("b", "other")] {
            sender
                .send(EmbedJob::Event {
                    session_id: session.into(),
                    event_id: text.into(),
                    text: text.into(),
                    position: None,
                })
                .unwrap();
        }
        let worker = spawn_embed_worker(rx, provider, dbs, None, emitter, &visibility);
        tokio::time::pause();
        let (lane, texts, first) = tokio::time::timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!((lane, texts), (Lane::Background, vec!["first".into()]));

        owner.replace(vec!["a".into(), "b".into()]);
        let (lane, texts, other) = tokio::time::timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!((lane, texts), (Lane::Interactive, vec!["other".into()]));
        other.send(()).unwrap();

        sender.close();
        tokio::task::yield_now().await;
        assert!(!worker.is_finished());
        first.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), worker)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            calls.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn issue_requests_coalesce_until_completion_and_release_failed_work() {
        let (sender, mut rx) = EmbedSender::channel();
        let job = || EmbedJob::resource("cairn://p/proj/1", "title\\nbody".into());
        sender.send(job()).unwrap();
        sender.send(job()).unwrap();
        let first = rx.jobs.try_recv().unwrap();
        assert!(rx.jobs.try_recv().is_err());
        sender.send(job()).unwrap();
        assert!(rx.jobs.try_recv().is_err());
        drop(first);
        sender.send(job()).unwrap();
        assert!(rx.jobs.try_recv().is_ok());
        assert!(sender.requests.lock().unwrap().pending.is_empty());
    }

    #[test]
    fn a_filing_raises_the_sweeps_queued_request_out_of_the_background() {
        let (sender, mut rx) = EmbedSender::channel();
        let job = || EmbedJob::resource("cairn://p/proj/1", "title\nbody".into());
        sender.send_background(job()).unwrap();
        let queued = rx.jobs.try_recv().unwrap();
        assert!(queued.is_background());
        sender.send(job()).unwrap();
        assert!(
            rx.jobs.try_recv().is_err(),
            "coalesced into the queued request"
        );
        assert!(!queued.is_background());
    }

    #[test]
    fn issue_requests_do_not_coalesce_across_a_delete() {
        let (sender, mut rx) = EmbedSender::channel();
        let uri = "cairn://p/proj/1";
        let issue = || EmbedJob::resource(uri, "same text".into());
        sender.send(issue()).unwrap();
        let before = rx.jobs.try_recv().unwrap();
        sender.send(EmbedJob::resource(uri, String::new())).unwrap();
        sender.send(issue()).unwrap();
        assert!(matches!(
            rx.jobs.try_recv().unwrap(),
            EmbedJob::ResourceDelete { .. }
        ));
        let after = rx.jobs.try_recv().unwrap();
        drop(before);
        sender.send(issue()).unwrap();
        assert!(rx.jobs.try_recv().is_err());
        drop(after);
        sender.send(issue()).unwrap();
        assert!(rx.jobs.try_recv().is_ok());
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
                session_id: "session".into(),
                event_id: "event-1".into(),
                text: event,
                position: None,
            },
            EmbedJob::Event {
                session_id: "session".into(),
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
